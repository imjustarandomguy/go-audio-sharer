# Go Audio Sharer

A high-performance, low-latency UDP and WebSocket service for streaming system loopback audio from a **Linux** host across a local network to **cross-platform clients** (Linux, Windows, macOS, or any web browser).

## Platform Support

| Component | Supported Platforms | Notes |
|-----------|---------------------|-------|
| **Server** (`audio_server`) | **Linux** | Captures system audio loopback via PulseAudio / PipeWire (`Monitor of <sink>`) |
| **Native Client** (`audio_client`) | **Linux, Windows, macOS** | Uses `malgo` (miniaudio) for playback and `systray` for the system tray UI |
| **Web Player** | **Any modern browser** | Built into the server over HTTP/WebSocket (`:8080` by default) |

## Features

- **Low Latency**: Single-MTU UDP PCM streaming (5 ms packets, zero head-of-line blocking) with lock-free SPSC jitter buffering and adaptive clock-drift compensation.
- **On-Demand Capture**: Captures and streams audio only while at least one client is connected.
- **Built-in Web Player**: Zero-install browser player served over HTTP/WebSocket (`:8080` by default) with output device selection.
- **System Tray UI**: Both the Linux server and the cross-platform client run in the system tray (or headless via `-no-tray`).
- **Automatic Reconnect**: Client reconnects automatically with exponential backoff and immediately upon network recovery (such as waking from sleep).
- **Network Interface Binding**: Optionally bind client connections to a specific LAN interface to bypass VPN tunnels or virtual adapters.
- **Device Selection & Default Following**: Pin capture/playback to a specific audio device or automatically follow OS default device changes.
- **AVRCP / MPRIS2 Media Key Forwarding (Linux)**: Forward Bluetooth earbud or desktop media keys (Play/Pause, Next, Previous, Stop) from the client back to the server over the same UDP port.
- **On-Demand Bidirectional Microphone (Linux)**: Create a PipeWire/PulseAudio virtual microphone (`Audio Sharer Mic`) on the server that only requests mic audio from the client while an app is actively recording—with automatic Bluetooth A2DP ↔ HFP profile switching on the client.
- **Live Latency Presets & Sleep Inhibition**: Switch end-to-end latency presets (`Turbo`, `Low`, `Normal`, `Smooth`) live from the server tray with automatic sync to connected clients, and automatically inhibit Linux auto-suspend while actively streaming.
- **Configurable**: Adjustable sample rate, channels, buffer size, target latency, and playback volume (16-bit PCM).

## Build

```bash
# Build the server (Linux) and client (native platform)
go build -o audio_server ./cmd/server
go build -o audio_client ./cmd/client

# Build the Windows client (cross-compile from Linux with mingw-w64)
./build_windows.sh
```

### Linux Build Dependencies

Both the system tray (`systray`) and audio backend (`malgo`) require `cgo` and native development headers:

```bash
# Debian / Ubuntu
sudo apt install build-essential libgtk-3-dev libayatana-appindicator3-dev libasound2-dev

# Arch Linux
sudo pacman -S --needed base-devel gtk3 libayatana-appindicator alsa-lib
```

### Building the Windows Client

Because `malgo` (miniaudio) uses `cgo`, building `audio_client.exe` requires a C toolchain targeting Windows—either natively on Windows or cross-compiled from Linux with `mingw-w64`:

```bash
# Native build on Windows:
go build -o audio_client.exe -ldflags "-H windowsgui" ./cmd/client

# Cross-compile from Linux with mingw-w64:
CGO_ENABLED=1 GOOS=windows CC=x86_64-w64-mingw32-gcc \
  go build -o audio_client.exe -ldflags "-H windowsgui" ./cmd/client
```

## Server Usage (Linux)

The server runs on Linux and captures system loopback audio from a PulseAudio or PipeWire monitor source.

```bash
./audio_server [flags]
```

| Flag            | Description                                                                                        | Default   |
|-----------------|----------------------------------------------------------------------------------------------------|-----------|
| `-port`         | UDP port to listen on                                                                              | `5001`    |
| `-bind`         | Optional IP address to bind the UDP listener to                                                    | (all)     |
| `-device`       | Audio device to loopback from (substring match)                                                    | (default) |
| `-latency-mode` | End-to-end latency preset: `turbo`, `low`, `normal`, or `smooth` (empty = use saved server config) | (config)  |
| `-buffer-ms`    | Capture buffer size in milliseconds (overrides preset capture buffer when explicitly set)          | `10`      |
| `-rate`         | Sample rate in Hz                                                                                  | `48000`   |
| `-channels`     | Number of audio channels                                                                           | `2`       |
| `-web-addr`     | Listen address for the HTTP/WebSocket web player                                                   | `:8080`   |
| `-no-tray`      | Run headless without a system tray icon                                                            | `false`   |
| `-virtual-mic`  | Create a PipeWire/PulseAudio virtual mic (`Audio Sharer Mic`) with on-demand return audio (Linux)  | `false`   |
| `-media-keys`   | Dispatch incoming client MPRIS2/AVRCP media keys to local media players (Linux)                    | `true`    |

Audio is streamed as **16-bit signed little-endian PCM**.

### Web Player

The server hosts an embedded web player at `http://<server-ip>:8080` (configurable via `-web-addr`). Open the URL in any modern browser on the LAN and click **Connect** to listen without installing the native client.

### Server Tray Menu

The server tray menu displays the active UDP and web player addresses and provides:
- **Connected clients** count (updated live across UDP and WebSocket clients)
- **Open Web Player** (launches the web player in the default browser)
- **Audio Device**: select a specific output device to loop back, or *Default (follow)* to track system default changes
- **Latency Mode**: switch between `Turbo (Wired)`, `Low (Balanced)`, `Normal (Wi-Fi)`, and `Smooth (High Stability)`—persisted in `~/.config/audio-sharer/server.json` and broadcast live to connected clients
- **Restart**: re-initialize audio capture
- **Quit**

#### Desktop Autostart (Linux)

Because the system tray requires an active desktop session, you can start the tray server on login using an XDG autostart entry:

```bash
mkdir -p ~/.local/bin ~/.config/autostart
cp audio_server ~/.local/bin/
cp autostart/audio-sharer-server.desktop ~/.config/autostart/
# Update Exec= in ~/.config/autostart/audio-sharer-server.desktop if ~/.local/bin is not in your session PATH
```

#### Headless Systemd Service (Linux)

To run the server in the background without a tray icon, use `-no-tray` with a systemd user service:

```bash
mkdir -p ~/.local/bin ~/.config/systemd/user/
cp audio_server ~/.local/bin/
cp audio-sharer.service ~/.config/systemd/user/

systemctl --user daemon-reload
systemctl --user enable --now audio-sharer
```

## Client Usage

```bash
./audio_client [flags]
```

| Flag               | Description                                                                            | Default  |
|--------------------|----------------------------------------------------------------------------------------|----------|
| `-server`          | Server address override (`host:port`)                                                  | (config) |
| `-device`          | Audio output device override (substring match)                                         | (config) |
| `-latency`         | Playback latency override in ms (`0` = use config / server preset; pins client)        | `0`      |
| `-latency-mode`    | Playback latency preset override (`turbo`, `low`, `normal`, `smooth`; pins client)     | (config) |
| `-autoconnect`     | Connect automatically on launch                                                        | `true`   |
| `-no-tray`         | Run headless without a tray icon; print status to terminal                             | `false`  |
| `-media-keys`      | Export MPRIS2 player to forward local/Bluetooth AVRCP media keys to the server (Linux) | `false`  |
| `-mic`             | Stream reverse microphone audio on demand when requested by the server                 | `false`  |
| `-mic-device`      | Microphone input device override (substring match)                                     | (auto)   |
| `-bt-auto-profile` | Automatically switch matching Bluetooth card A2DP ↔ HFP while `-mic` is active (Linux) | `true`   |

Example with CLI overrides:

```bash
./audio_client \
  -server 192.168.1.10:5001 \
  -device "Headphones" \
  -latency 20 \
  -no-tray
```

### Client Tray Menu

Right-click the client tray icon to access:
- **Start** / **Stop** / **Restart** / **Exit**
- **Server**: view the target server address, open the JSON config file in the default editor, or reload configuration from disk
- **Network Interface**: bind to a specific LAN interface (e.g. `Ethernet` or `Wi-Fi`) or use *Automatic (default)*
- **Audio Device**: pin playback to a specific output device or use *Default (follow)* to track the OS default output
- **Volume**: `Mute`, `25%`, `50%`, `75%`, `100%`
- **Latency Mode**: named playback latency presets (`Turbo (Wired)`, `Low (Balanced)`, `Normal (Wi-Fi)`, `Smooth (High Stability)`) synced live with the server unless pinned via CLI flags
- **Status & Live Latency**: current connection state and buffered playback latency readout

### Windows Client

`audio_client.exe` is built as a Windows GUI application (`-H windowsgui`) so it runs in the system tray without a console window. To launch it automatically on sign-in, place a shortcut to `audio_client.exe` in the Startup folder (`Win+R` → `shell:startup`).

### Configuration Files

Client and server settings are persisted as JSON:

- **Client (Linux)**: `~/.config/audio-sharer/client.json`
- **Client (Windows)**: `%APPDATA%\audio-sharer\client.json`
- **Server (Linux)**: `~/.config/audio-sharer/server.json` (stores `latency_mode`)

```json
{
  "server": "192.168.1.10:5001",
  "interface": "",
  "device": "",
  "latency_ms": 10,
  "auto_connect": true,
  "volume": 1.0
}
```

- `interface`: Leave `""` to use OS default routing, or set to a network interface name (e.g. `"Ethernet"`, `"eth0"`) to bind outbound traffic to that interface's IPv4 address.
- `device`: Leave `""` to follow the system default output device, or specify a device name substring.

### Logs

The client logs events to:

- **Linux**: `~/.config/audio-sharer/client.log` (and `stderr` when launched from a terminal)
- **Windows**: `%APPDATA%\audio-sharer\client.log`

### Remote Audio Hub & Switcher Script (Linux)

You can use a second Linux machine (such as a laptop wired to speakers and/or paired with Bluetooth earbuds) as a remote audio hub over a single UDP port (`:5001`):

1. **Server**: run `./audio_server -virtual-mic` (keeps `-media-keys` enabled by default).
   - Creates a PipeWire/PulseAudio virtual microphone named **Audio Sharer Mic**.
   - Watches `pactl subscribe` / `pactl list source-outputs` and only tells the client to enable its microphone while a real app (e.g. Discord, browser call) is actively recording from **Audio Sharer Mic** (ignoring desktop VU peak meters and debouncing brief stops).
   - Dispatches incoming media keys (`PlayPause`, `Next`, `Previous`, `Stop`) over session D-Bus to active MPRIS2 media players.
2. **Client**: run `./audio_client -no-tray -server <ip>:5001 -media-keys -mic -device "<output>"`.
   - Registers an MPRIS2 player (`org.mpris.MediaPlayer2.audio_sharer_client`) with `PlaybackStatus: Playing` while connected, and if permitted, exclusively grabs the matching Bluetooth headset's AVRCP evdev input device (`EVIOCGRAB` on `*(AVRCP)`) while streaming so earbud buttons take priority over local media players (`mpv`, browser tabs, etc.) without touching your keyboard or remote.
   - To allow non-root exclusive AVRCP grab on Linux (without adding yourself to the `input` group), install a narrow udev rule on the client machine:
     `SUBSYSTEM=="input", KERNEL=="event*", ATTRS{name}=="*(AVRCP)", TAG+="uaccess"`
   - When the server requests mic audio, switches the matching Bluetooth card (if `-bt-auto-profile` is enabled) to a headset HFP profile (`headset-head-unit-msbc` / `headset-head-unit`), streams 16 kHz mono 16-bit PCM back over the same UDP socket, and restores the saved A2DP profile as soon as recording stops or the client exits.
3. **Desktop Shortcut Helper (`scripts/remote-audio-switch`)**:
   - Bind `scripts/remote-audio-switch speakers` (e.g. `F6`) and `scripts/remote-audio-switch earbuds` (e.g. `F10`) in KDE/GNOME shortcuts.
   - Creates and selects a silent PipeWire null sink (`Remote Audio`) on the PC, wakes the remote laptop via Wake-on-LAN / WoWLAN if asleep, launches `audio_client` on the laptop over SSH, and starts a background `pactl subscribe` watcher that automatically stops `audio_client` on the laptop as soon as you switch your PC back to any local audio output.
   - Stop manually at any time with `scripts/remote-audio-switch stop`.
   - Configure your host/MAC/device settings in `~/.config/audio-sharer/remote-hub.env` (or via environment variables: `PC_IP`, `LAPTOP_SSH`, `LAPTOP_WIRED_MAC`, `LAPTOP_WIFI_MACS`, `BROADCAST_IP`, `WIRED_BROADCAST_IP`, `WALL_SPEAKER_DEVICE`, `EARBUDS_MAC`, `EARBUDS_DEVICE`).

## Tests

```bash
go test -race ./...
```
