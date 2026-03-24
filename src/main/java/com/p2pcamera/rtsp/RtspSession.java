package com.p2pcamera.rtsp;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Represents one RTSP client session.
 *
 * State machine:
 *   INIT → READY (after SETUP) → PLAYING (after PLAY) → INIT (after TEARDOWN)
 *
 * Once PLAYING, the associated RTP sender thread pushes JPEG frames
 * as MJPEG/RTP (PT=26) UDP datagrams to the client's RTP port.
 */
public class RtspSession {

    private static final Logger log = LoggerFactory.getLogger(RtspSession.class);

    public enum State { INIT, READY, PLAYING }

    private final String  sessionId;
    private final String  cameraSessionId;   // links to CameraStreamService session
    private volatile State state = State.INIT;

    // Client RTP destination (filled in by SETUP)
    private InetAddress clientAddress;
    private int         clientRtpPort;
    private int         clientRtcpPort;

    // Our RTP sender socket
    private DatagramSocket rtpSocket;
    private final AtomicBoolean playing = new AtomicBoolean(false);

    // Packetizer (one per RTSP session, owns the sequence counter + SSRC)
    private final RtpMjpegPacketizer packetizer;

    // Cached JPEG dimensions (filled in from first decoded frame)
    private int frameWidth  = 0;
    private int frameHeight = 0;

    public RtspSession(String sessionId, String cameraSessionId) {
        this.sessionId       = sessionId;
        this.cameraSessionId = cameraSessionId;
        this.packetizer      = new RtpMjpegPacketizer(sessionId.hashCode());
    }

    // ── Accessors ──────────────────────────────────────────────────────────

    public String  getSessionId()       { return sessionId; }
    public String  getCameraSessionId() { return cameraSessionId; }
    public State   getState()           { return state; }
    public boolean isPlaying()          { return playing.get(); }
    public int     getClientRtpPort()   { return clientRtpPort; }

    public void setClientEndpoint(InetAddress addr, int rtpPort, int rtcpPort) {
        this.clientAddress  = addr;
        this.clientRtpPort  = rtpPort;
        this.clientRtcpPort = rtcpPort;
    }

    public void setFrameDimensions(int w, int h) {
        this.frameWidth  = w;
        this.frameHeight = h;
    }

    // ── State transitions ──────────────────────────────────────────────────

    public void setup() throws Exception {
        rtpSocket = new DatagramSocket();
        state = State.READY;
        log.info("[RTSP {}] SETUP — RTP socket on local port {}", sessionId,
                 rtpSocket.getLocalPort());
    }

    public void play() {
        state = State.PLAYING;
        playing.set(true);
        log.info("[RTSP {}] PLAY — sending RTP to {}:{}", sessionId,
                 clientAddress.getHostAddress(), clientRtpPort);
    }

    public void teardown() {
        playing.set(false);
        state = State.INIT;
        if (rtpSocket != null && !rtpSocket.isClosed()) {
            rtpSocket.close();
        }
        log.info("[RTSP {}] TEARDOWN", sessionId);
    }

    // ── RTP frame delivery ─────────────────────────────────────────────────

    /**
     * Send one JPEG frame to the client as one or more MJPEG/RTP UDP packets.
     * Called by the RTP sender thread for every frame from the camera queue.
     */
    public void sendFrame(byte[] jpegData) {
        if (!playing.get() || rtpSocket == null || rtpSocket.isClosed()) return;
        if (clientAddress == null) return;

        try {
            var packets = packetizer.packetize(jpegData, frameWidth, frameHeight);
            for (byte[] pkt : packets) {
                DatagramPacket dp = new DatagramPacket(
                    pkt, pkt.length,
                    new InetSocketAddress(clientAddress, clientRtpPort));
                rtpSocket.send(dp);
            }
        } catch (Exception e) {
            log.warn("[RTSP {}] RTP send error: {}", sessionId, e.getMessage());
            playing.set(false);
        }
    }

    // ── SDP ───────────────────────────────────────────────────────────────

    /**
     * Generate the SDP (Session Description Protocol) body for DESCRIBE response.
     *
     * Tells VLC:
     *  - One video track, RTP/AVP, payload type 26 (MJPEG)
     *  - 90 kHz clock
     *  - Dynamic unicast (client gets port from SETUP)
     */
    public String buildSdp(String serverHost, String streamPath) {
        return "v=0\r\n"
             + "o=- 0 0 IN IP4 " + serverHost + "\r\n"
             + "s=WiFi Cam Stream\r\n"
             + "c=IN IP4 " + serverHost + "\r\n"
             + "t=0 0\r\n"
             + "a=tool:wifi-cam-stream\r\n"
             + "a=type:broadcast\r\n"
             + "a=control:*\r\n"
             + "m=video 0 RTP/AVP 26\r\n"
             + "a=rtpmap:26 JPEG/90000\r\n"
             + "a=control:" + streamPath + "\r\n";
    }
}
