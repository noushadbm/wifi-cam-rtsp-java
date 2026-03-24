# WiFi Cam Stream — Spring Boot

A Spring Boot web server that streams live MJPEG video from PPPP/CS2 P2P WiFi cameras
(YsxLite / TBBT family) directly to a web browser — no proprietary app needed.

Built on top of the reverse-engineered protocol from
[wifi-cam-rev-eng-java](https://github.com/noushadbm/wifi-cam-rev-eng-java).

---

## Architecture

```
Browser  ←────── multipart/x-mixed-replace ──────  Spring Boot
                       (MJPEG over HTTP)
                              │
                    CameraStreamService
                    (BlockingQueue<byte[]>)
                              │
                    P2PProtocolEngine
                    (UDP DatagramSocket)
                              │
                     WiFi Camera (LAN)
                    PPPP/CS2 binary protocol
```

### Key classes

| Class | Role |
|---|---|
| `P2PProtocolEngine` | All PPPP protocol: packet builders, discovery, handshake, login |
| `CameraStreamService` | Session management, background stream loop, JPEG frame queue |
| `CameraController` | REST API + MJPEG streaming endpoint |
| `StreamSession` | Per-session state (status, frame/byte counters) |
| `AsyncConfig` | Thread pool for background camera threads |

### Protocol flow (from reverse engineering)

```
LAN broadcast (MSG_LAN_SEARCH / MSG_LAN_SEARCH_EXT)
    ↓
Camera replies (MSG_PUNCH_PKT) → Device discovered
    ↓
MSG_PUNCH_TO (P2PRdy with device UID)
    ↓
MSG_ALIVE ↔ MSG_ALIVE_ACK (keepalive handshake)
    ↓
CMD_CONNECT_USER (0x2010) — XqBytesEnc'd credentials
    ↓
CMD_CONNECT_USER_ACK (0x2011) — returns 4-byte session ticket
    ↓
CMD_VIDEO_PARAM_SET (0x1830) — set resolution
CMD_START_VIDEO (0x1030) — begin stream
    ↓
DRW data packets → JPEG frames (stream_type 0x03)
                 → G.711 audio  (stream_type 0x06)
```

---

## Requirements

- Java 21+
- Maven 3.8+
- Camera and server on the **same LAN subnet**

---

## Build & Run

```bash
# Build
mvn clean package -DskipTests

# Run
java -jar target/wifi-cam-stream-1.0.0.jar

# Or with Maven directly
mvn spring-boot:run
```

Open `http://localhost:8080` in your browser.

---

## Usage

1. Click **Scan Network** — discovers P2P cameras on your LAN via UDP broadcast
2. Select a camera from the list
3. Enter credentials (default: `admin` / `WuZfSZHC`)
4. Click **Connect** — the live MJPEG feed appears in the browser

---

## REST API

| Method | Endpoint | Description |
|---|---|---|
| GET | `/api/devices` | Scan LAN and return discovered cameras |
| POST | `/api/sessions` | Start a streaming session |
| GET | `/api/sessions` | List all sessions |
| GET | `/api/sessions/{id}` | Get session status & stats |
| DELETE | `/api/sessions/{id}` | Stop a session |
| GET | `/api/stream/{id}` | MJPEG stream (for `<img src="...">`) |

### POST /api/sessions body

```json
{
  "deviceUid": "XXXX-012345-ABCDEF",
  "username": "admin",
  "password": "WuZfSZHC"
}
```

---

## Configuration

`src/main/resources/application.properties`:

```properties
server.port=8080
camera.default-username=admin
camera.default-password=WuZfSZHC
camera.discovery-timeout-ms=2000
```

---

## How MJPEG streaming works

The `/api/stream/{sessionId}` endpoint responds with
`Content-Type: multipart/x-mixed-replace;boundary=mjpeg_frame`.

Each frame is pushed as:
```
\r\n--mjpeg_frame\r\n
Content-Type: image/jpeg\r\n\r\n
<raw JPEG bytes>
```

The browser's `<img>` tag natively understands this format and replaces the
displayed image on each frame arrival — giving real-time video without WebSockets
or any JavaScript video library.
