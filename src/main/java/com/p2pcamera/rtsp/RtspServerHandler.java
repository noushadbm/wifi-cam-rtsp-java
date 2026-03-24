package com.p2pcamera.rtsp;

import com.p2pcamera.service.CameraStreamService;
import io.netty.buffer.Unpooled;
import io.netty.channel.*;
import io.netty.handler.codec.http.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Netty channel handler implementing RTSP/1.0 server state machine.
 *
 * KEY DESIGN: VLC opens a NEW TCP connection for each RTSP method.
 * DESCRIBE, SETUP, and PLAY each arrive on separate channels with
 * separate handler instances. This means we CANNOT store RtspSession
 * as an instance field on the handler — it would be null on subsequent
 * connections.
 *
 * Solution: RtspSession objects live in a static ConcurrentHashMap keyed
 * by camera session ID (extracted from the RTSP URI). Every handler
 * instance shares the same map and looks up the session by URI on each
 * request.
 *
 * RTSP URL format:  rtsp://host:8554/camera/{cameraSessionId}
 *
 * Flow (each method may arrive on a different TCP connection):
 *   VLC → OPTIONS  /camera/{id}   → Public header (any connection)
 *   VLC → DESCRIBE /camera/{id}   → SDP; creates RtspSession in map
 *   VLC → SETUP    /camera/{id}   → Transport; looks up session by URI
 *   VLC → PLAY     /camera/{id}   → Starts RTP sender; looks up by URI
 *   VLC → TEARDOWN /camera/{id}   → Stops sender; removes from map
 */
@ChannelHandler.Sharable
public class RtspServerHandler extends SimpleChannelInboundHandler<HttpObject> {

    private static final Logger log = LoggerFactory.getLogger(RtspServerHandler.class);

    // Shared across all handler instances — keyed by cameraSessionId
    // so any VLC connection can find the RtspSession by URI
    private static final Map<String, RtspSession> sessions = new ConcurrentHashMap<>();

    private final CameraStreamService cameraStreamService;
    private final RtpSenderService    rtpSenderService;
    private final String              serverHost;
    private final int                 rtspPort;

    public RtspServerHandler(CameraStreamService cameraStreamService,
                             RtpSenderService rtpSenderService,
                             String serverHost,
                             int rtspPort) {
        this.cameraStreamService = cameraStreamService;
        this.rtpSenderService    = rtpSenderService;
        this.serverHost          = serverHost;
        this.rtspPort            = rtspPort;
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, HttpObject msg) {
        if (!(msg instanceof FullHttpRequest req)) return;

        String method = req.method().name();
        String uri    = req.uri();
        String cseq   = req.headers().get("CSeq", "0");

        log.info("[RTSP] {} {} CSeq={}", method, uri, cseq);

        switch (method) {
            case "OPTIONS"  -> handleOptions(ctx, cseq);
            case "DESCRIBE" -> handleDescribe(ctx, uri, cseq);
            case "SETUP"    -> handleSetup(ctx, req, uri, cseq);
            case "PLAY"     -> handlePlay(ctx, req, uri, cseq);
            case "PAUSE"    -> handlePause(ctx, uri, cseq);
            case "TEARDOWN" -> handleTeardown(ctx, uri, cseq);
            default         -> send(ctx, cseq, 501, "Not Implemented", null, null);
        }
    }

    // ── OPTIONS ────────────────────────────────────────────────────────────

    private void handleOptions(ChannelHandlerContext ctx, String cseq) {
        FullHttpResponse resp = buildResponse(cseq, 200, "OK", null, null);
        resp.headers().set("Public",
            "OPTIONS, DESCRIBE, SETUP, PLAY, PAUSE, TEARDOWN");
        ctx.writeAndFlush(resp);
    }

    // ── DESCRIBE ───────────────────────────────────────────────────────────

    private void handleDescribe(ChannelHandlerContext ctx, String uri, String cseq) {
        String camId = extractCameraSessionId(uri);
        if (camId == null || cameraStreamService.getSession(camId) == null) {
            log.warn("[RTSP] DESCRIBE — camera session not found: {}", camId);
            send(ctx, cseq, 404, "Not Found", null, null);
            return;
        }

        // Create the RtspSession now and store it by cameraSessionId.
        // Subsequent SETUP/PLAY on different connections will find it here.
        RtspSession rtspSession = sessions.computeIfAbsent(camId, id -> {
            String rtspId = id.substring(0, 8);   // short readable ID
            log.info("[RTSP] Creating RtspSession {} for camera {}", rtspId, id);
            return new RtspSession(rtspId, id);
        });

        String baseUri = "rtsp://" + serverHost + ":" + rtspPort + "/camera/" + camId;
        String sdp = rtspSession.buildSdp(serverHost, baseUri);
        byte[] sdpBytes = sdp.getBytes(StandardCharsets.UTF_8);

        FullHttpResponse resp = buildResponse(cseq, 200, "OK",
                "application/sdp", sdpBytes);
        resp.headers().set("Content-Base", baseUri + "/");
        ctx.writeAndFlush(resp);
        log.info("[RTSP] DESCRIBE → SDP sent (session={} camera={})",
                 rtspSession.getSessionId(), camId);
    }

    // ── SETUP ──────────────────────────────────────────────────────────────

    private void handleSetup(ChannelHandlerContext ctx, FullHttpRequest req,
                             String uri, String cseq) {
        String camId = extractCameraSessionId(uri);
        RtspSession rtspSession = (camId != null) ? sessions.get(camId) : null;

        if (rtspSession == null) {
            log.warn("[RTSP] SETUP — no session for URI: {}", uri);
            // VLC may send DESCRIBE and SETUP on same connection in some modes;
            // if session missing, create it now as a fallback
            if (camId != null && cameraStreamService.getSession(camId) != null) {
                rtspSession = sessions.computeIfAbsent(camId,
                    id -> new RtspSession(id.substring(0, 8), id));
            } else {
                send(ctx, cseq, 404, "Not Found", null, null);
                return;
            }
        }

        // Parse Transport header: RTP/AVP;unicast;client_port=XXXX-YYYY
        String transport = req.headers().get("Transport", "");
        int[] ports = parseClientPorts(transport);
        if (ports == null) {
            log.warn("[RTSP] SETUP — cannot parse client_port from Transport: {}", transport);
            send(ctx, cseq, 461, "Unsupported Transport", null, null);
            return;
        }

        try {
            InetSocketAddress clientAddr =
                (InetSocketAddress) ctx.channel().remoteAddress();
            rtspSession.setClientEndpoint(clientAddr.getAddress(), ports[0], ports[1]);
            rtspSession.setup();

            FullHttpResponse resp = buildResponse(cseq, 200, "OK", null, null);
            resp.headers().set("Session",   rtspSession.getSessionId() + ";timeout=60");
            resp.headers().set("Transport",
                "RTP/AVP;unicast" +
                ";client_port="  + ports[0] + "-" + ports[1] +
                ";server_port=0-0");   // our RTP socket is ephemeral
            ctx.writeAndFlush(resp);
            log.info("[RTSP] SETUP OK — RTP will go to {}:{}",
                     clientAddr.getAddress().getHostAddress(), ports[0]);
        } catch (Exception e) {
            log.error("[RTSP] SETUP failed", e);
            send(ctx, cseq, 500, "Internal Server Error", null, null);
        }
    }

    // ── PLAY ───────────────────────────────────────────────────────────────

    private void handlePlay(ChannelHandlerContext ctx, FullHttpRequest req,
                            String uri, String cseq) {
        String camId = extractCameraSessionId(uri);
        RtspSession rtspSession = (camId != null) ? sessions.get(camId) : null;

        if (rtspSession == null || rtspSession.getState() == RtspSession.State.INIT) {
            log.warn("[RTSP] PLAY — session not ready for URI: {}", uri);
            send(ctx, cseq, 455, "Method Not Valid In This State", null, null);
            return;
        }

        rtspSession.play();
        rtpSenderService.startSending(rtspSession, camId);

        FullHttpResponse resp = buildResponse(cseq, 200, "OK", null, null);
        resp.headers().set("Session", rtspSession.getSessionId());
        resp.headers().set("Range",   "npt=0.000-");
        ctx.writeAndFlush(resp);
        log.info("[RTSP] PLAY started — RTP streaming to client");
    }

    // ── PAUSE ──────────────────────────────────────────────────────────────

    private void handlePause(ChannelHandlerContext ctx, String uri, String cseq) {
        String camId = extractCameraSessionId(uri);
        if (camId != null) {
            RtspSession s = sessions.get(camId);
            if (s != null) rtpSenderService.stopSending(s.getSessionId());
        }
        send(ctx, cseq, 200, "OK", null, null);
    }

    // ── TEARDOWN ───────────────────────────────────────────────────────────

    private void handleTeardown(ChannelHandlerContext ctx, String uri, String cseq) {
        String camId = extractCameraSessionId(uri);
        if (camId != null) {
            RtspSession s = sessions.remove(camId);
            if (s != null) {
                rtpSenderService.stopSending(s.getSessionId());
                s.teardown();
            }
        }
        send(ctx, cseq, 200, "OK", null, null);
        ctx.close();
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        // Channel closed without TEARDOWN — clean up if we can identify the session
        // (best-effort; the session map is the authoritative state)
        log.debug("[RTSP] Channel closed: {}", ctx.channel().remoteAddress());
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        log.warn("[RTSP] Channel exception ({}): {}", ctx.channel().remoteAddress(),
                 cause.getMessage());
        ctx.close();
    }

    // ── Helpers ────────────────────────────────────────────────────────────

    /**
     * Extract camera session ID from any RTSP URI variant:
     *   /camera/{id}
     *   /camera/{id}/
     *   /camera/{id}/trackID=0
     *   rtsp://host:port/camera/{id}
     */
    static String extractCameraSessionId(String uri) {
        if (uri == null) return null;
        // Strip scheme+host if present (rtsp://host:port/...)
        String path = uri.replaceFirst("^rtsp://[^/]+", "");
        // Strip query string, trailing slash, trackID suffix
        path = path.split("\\?")[0]
                   .replaceAll("/$", "")
                   .replaceAll("/trackID=\\d+$", "")
                   .replaceAll("/track\\d+$", "");
        String[] parts = path.split("/");
        // Expect: ["", "camera", "<sessionId>"]
        if (parts.length >= 3 && "camera".equals(parts[1])) {
            return parts[2];
        }
        return null;
    }

    /**
     * Parse client_port=XXXX-YYYY from Transport header.
     * Returns [rtpPort, rtcpPort] or null if unparseable.
     */
    private static int[] parseClientPorts(String transport) {
        if (transport == null) return null;
        for (String part : transport.split(";")) {
            part = part.trim();
            if (part.startsWith("client_port=")) {
                String portRange = part.substring("client_port=".length());
                String[] ports   = portRange.split("-");
                try {
                    int rtp  = Integer.parseInt(ports[0].trim());
                    int rtcp = (ports.length > 1)
                               ? Integer.parseInt(ports[1].trim())
                               : rtp + 1;
                    return new int[]{rtp, rtcp};
                } catch (NumberFormatException e) {
                    return null;
                }
            }
        }
        return null;
    }

    private void send(ChannelHandlerContext ctx, String cseq, int status,
                      String reason, String contentType, byte[] body) {
        ctx.writeAndFlush(buildResponse(cseq, status, reason, contentType, body));
    }

    /**
     * Build an RTSP/1.0 response using Netty's HTTP codec.
     * The status line says "HTTP/1.1" on the wire but RTSP clients
     * accept this because the status code and headers are what matter.
     * (For strict RTSP/1.0, we would write raw bytes; Netty's HTTP
     * codec is close enough for all major clients including VLC.)
     */
    private static FullHttpResponse buildResponse(String cseq, int status,
                                                   String reason,
                                                   String contentType,
                                                   byte[] body) {
        byte[] content = (body != null) ? body : new byte[0];

        FullHttpResponse resp = new DefaultFullHttpResponse(
            HttpVersion.HTTP_1_1,
            new HttpResponseStatus(status, reason),
            Unpooled.wrappedBuffer(content));

        resp.headers().set("CSeq",           cseq);
        resp.headers().set("Server",         "wifi-cam-stream/1.0");
        resp.headers().set("Content-Length", content.length);
        if (contentType != null && content.length > 0) {
            resp.headers().set("Content-Type", contentType);
        }
        return resp;
    }
}
