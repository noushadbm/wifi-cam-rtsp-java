package com.p2pcamera.controller;

import com.p2pcamera.model.Device;
import com.p2pcamera.model.StreamSession;
import com.p2pcamera.service.CameraStreamService;
import jakarta.servlet.http.HttpServletRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.io.IOException;
import java.util.List;
import java.util.Map;

/**
 * REST API — camera discovery, session management, status.
 *
 * MJPEG-over-HTTP has been replaced by RTSP. The session response now
 * includes an rtspUrl field that you paste directly into VLC:
 *   Media → Open Network Stream → rtsp://host:8554/camera/{sessionId}
 */
@RestController
@RequestMapping("/api")
@CrossOrigin(origins = "*")
public class CameraController {

    private static final Logger log = LoggerFactory.getLogger(CameraController.class);

    @Value("${rtsp.port:8554}")
    private int rtspPort;

    private final CameraStreamService streamService;

    public CameraController(CameraStreamService streamService) {
        this.streamService = streamService;
    }

    // ── Device discovery ───────────────────────────────────────────────────

    @GetMapping("/devices")
    public ResponseEntity<?> discoverDevices() {
        try {
            List<Device> devices = streamService.discoverDevices();
            List<Device.DeviceDto> dtos = devices.stream().map(Device::toDto).toList();
            return ResponseEntity.ok(Map.of("count", dtos.size(), "devices", dtos));
        } catch (IOException e) {
            log.error("Discovery error", e);
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                    .body(Map.of("error", "Discovery failed: " + e.getMessage()));
        }
    }

    // ── Session management ─────────────────────────────────────────────────

    @PostMapping("/sessions")
    public ResponseEntity<?> startSession(@RequestBody StartSessionRequest req,
                                          HttpServletRequest httpReq) {
        try {
            StreamSession session = streamService.startSession(
                    req.deviceUid(), req.username(), req.password());

            String rtspUrl = buildRtspUrl(httpReq, session.getSessionId());
            return ResponseEntity.ok(toDto(session, rtspUrl));

        } catch (IllegalArgumentException e) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND)
                    .body(Map.of("error", e.getMessage()));
        } catch (Exception e) {
            log.error("Failed to start session", e);
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                    .body(Map.of("error", e.getMessage()));
        }
    }

    @GetMapping("/sessions")
    public ResponseEntity<?> listSessions(HttpServletRequest httpReq) {
        var sessions = streamService.getAllSessions().values().stream()
                .map(s -> toDto(s, buildRtspUrl(httpReq, s.getSessionId())))
                .toList();
        return ResponseEntity.ok(Map.of("sessions", sessions));
    }

    @GetMapping("/sessions/{id}")
    public ResponseEntity<?> getSession(@PathVariable String id,
                                        HttpServletRequest httpReq) {
        StreamSession session = streamService.getSession(id);
        if (session == null) return ResponseEntity.notFound().build();
        return ResponseEntity.ok(toDto(session, buildRtspUrl(httpReq, id)));
    }

    @DeleteMapping("/sessions/{id}")
    public ResponseEntity<?> stopSession(@PathVariable String id) {
        streamService.stopSession(id);
        return ResponseEntity.ok(Map.of("stopped", id));
    }

    // ── Debug ──────────────────────────────────────────────────────────────

    @GetMapping("/sessions/{id}/debug")
    public ResponseEntity<?> debugSession(@PathVariable String id) {
        StreamSession s = streamService.getSession(id);
        if (s == null) return ResponseEntity.notFound().build();

        Map<String, Object> body = new java.util.LinkedHashMap<>();
        body.put("sessionId",          s.getSessionId());
        body.put("status",             s.getStatus().name());
        body.put("udpTotal",           s.getTotalUdpPkts());
        body.put("drwDataPkts",        s.getDrwDataPkts());
        body.put("frameHeaderHit",     s.getFrameHeaderHit());
        body.put("jpegHeaderHit",      s.getJpegHeaderHit());
        body.put("continuations",      s.getContinuations());
        body.put("unknownPkts",        s.getUnknownPkts());
        body.put("framesPublished",    s.getFrameCount());
        body.put("audioChunks",        s.getAudioChunks());
        body.put("firstDrwPayloadHex", s.getFirstDrwPayloadHex());
        return ResponseEntity.ok(body);
    }

    // ── Helpers ────────────────────────────────────────────────────────────

    private String buildRtspUrl(HttpServletRequest req, String sessionId) {
        String host = req.getServerName();
        return "rtsp://" + host + ":" + rtspPort + "/camera/" + sessionId;
    }

    private Map<String, Object> toDto(StreamSession s, String rtspUrl) {
        return Map.of(
                "sessionId",   s.getSessionId(),
                "deviceUid",   s.getDevice().uid(),
                "deviceAddr",  s.getDevice().addressString(),
                "status",      s.getStatus().name(),
                "frameCount",  s.getFrameCount(),
                "audioChunks", s.getAudioChunks(),
                "videoBytes",  s.getVideoBytes(),
                "startedAt",   s.getStartedAt().toString(),
                "error",       s.getErrorMessage() != null ? s.getErrorMessage() : "",
                "rtspUrl",     rtspUrl
        );
    }

    public record StartSessionRequest(String deviceUid, String username, String password) {}
}
