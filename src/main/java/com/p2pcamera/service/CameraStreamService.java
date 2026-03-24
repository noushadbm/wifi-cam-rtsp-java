package com.p2pcamera.service;

import com.p2pcamera.model.Device;
import com.p2pcamera.model.StreamSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.util.*;
import java.util.concurrent.*;

/**
 * Manages P2P camera streaming sessions.
 *
 * For each active session, a background thread runs the PPPP protocol loop
 * and pushes decoded JPEG frames into a per-session BlockingQueue.
 * The REST controller drains the queue and pushes frames to the browser
 * via multipart/x-mixed-replace (MJPEG-over-HTTP).
 *
 * NOTE on @Async:
 * The actual stream loop (@Async method) lives in StreamLoopExecutor — a
 * separate Spring bean. This is required because @Async relies on Spring's
 * AOP proxy: the proxy only intercepts calls that come in from OUTSIDE the
 * bean. If runStreamLoop() lived here and was called via `this.runStreamLoop()`,
 * the proxy would be bypassed and the method would block the HTTP thread.
 */
@Service
public class CameraStreamService {

    private static final Logger log = LoggerFactory.getLogger(CameraStreamService.class);

    private final P2PProtocolEngine engine;
    private final StreamLoopExecutor loopExecutor;

    @Value("${camera.default-username:admin}")
    private String defaultUsername;

    @Value("${camera.default-password:WuZfSZHC}")
    private String defaultPassword;

    @Value("${camera.discovery-timeout-ms:2000}")
    private int discoveryTimeoutMs;

    /** Active sessions keyed by sessionId. */
    private final ConcurrentMap<String, StreamSession>               sessions    = new ConcurrentHashMap<>();
    /** Per-session JPEG frame queues — bounded to avoid memory pressure. */
    private final ConcurrentMap<String, LinkedBlockingQueue<byte[]>> frameQueues = new ConcurrentHashMap<>();
    /** Latest discovered devices. */
    private volatile List<Device> discoveredDevices = List.of();

    public CameraStreamService(P2PProtocolEngine engine, StreamLoopExecutor loopExecutor) {
        this.engine       = engine;
        this.loopExecutor = loopExecutor;
    }

    // ═══════════════════════════════════════════════════════════════════════
    //  Discovery
    // ═══════════════════════════════════════════════════════════════════════

    public List<Device> discoverDevices() throws IOException {
        log.info("Starting LAN discovery (timeout={}ms)...", discoveryTimeoutMs);
        discoveredDevices = engine.discoverDevices(discoveryTimeoutMs);
        log.info("Discovery complete — {} device(s) found", discoveredDevices.size());
        return discoveredDevices;
    }

    public List<Device> getDiscoveredDevices() {
        return discoveredDevices;
    }

    // ═══════════════════════════════════════════════════════════════════════
    //  Session management
    // ═══════════════════════════════════════════════════════════════════════

    /**
     * Start a new streaming session for the given device.
     *
     * @param deviceUid  UID of a previously discovered device
     * @param username   Camera login username (null = use default)
     * @param password   Camera login password (null = use default)
     * @return the created StreamSession
     */
    public StreamSession startSession(String deviceUid, String username, String password) {
        Device device = discoveredDevices.stream()
                .filter(d -> d.uid().equals(deviceUid))
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Unknown device: " + deviceUid));

        String sessionId = UUID.randomUUID().toString();
        StreamSession session = new StreamSession(sessionId, device);
        sessions.put(sessionId, session);

        // Bounded queue: hold up to 10 frames to smooth over brief stalls
        LinkedBlockingQueue<byte[]> frameQueue = new LinkedBlockingQueue<>(10);
        frameQueues.put(sessionId, frameQueue);

        String user = (username != null && !username.isBlank()) ? username : defaultUsername;
        String pass = (password != null && !password.isBlank()) ? password : defaultPassword;

        // Delegate to StreamLoopExecutor — calling @Async through its Spring proxy
        // so the loop genuinely runs on a background cam-stream-N thread.
        loopExecutor.runStreamLoop(session, user, pass, frameQueue);

        log.info("Session {} created for device {}", sessionId, deviceUid);
        return session;
    }

    /** Stop an active session by ID. */
    public void stopSession(String sessionId) {
        StreamSession session = sessions.get(sessionId);
        if (session != null) {
            session.setStatus(StreamSession.Status.STOPPED);
            log.info("Session {} stop requested", sessionId);
        }
    }

    public StreamSession getSession(String sessionId) {
        return sessions.get(sessionId);
    }

    public Map<String, StreamSession> getAllSessions() {
        return Collections.unmodifiableMap(sessions);
    }

    /**
     * Poll the next JPEG frame for a session (blocks up to timeoutMs).
     *
     * @return raw JPEG bytes, or null on timeout/session-end
     */
    public byte[] pollFrame(String sessionId, long timeoutMs) throws InterruptedException {
        LinkedBlockingQueue<byte[]> queue = frameQueues.get(sessionId);
        if (queue == null) return null;
        return queue.poll(timeoutMs, TimeUnit.MILLISECONDS);
    }

}
