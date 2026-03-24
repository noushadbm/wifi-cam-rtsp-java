package com.p2pcamera.rtsp;

import com.p2pcamera.service.CameraStreamService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Async;
import org.springframework.stereotype.Service;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Drains JPEG frames from a camera session's BlockingQueue and forwards
 * them as RTP/MJPEG UDP packets to each active RTSP client session.
 *
 * One sender thread per RTSP session (not per camera) — multiple VLC
 * clients can watch the same camera stream independently.
 *
 * The @Async annotation on startSending() puts each sender on a
 * cam-stream-N thread (defined in AsyncConfig), same thread pool as
 * the camera receive loop.
 */
@Service
public class RtpSenderService {

    private static final Logger log = LoggerFactory.getLogger(RtpSenderService.class);

    private final CameraStreamService cameraStreamService;

    // Track which RTSP sessions are actively sending
    private final Map<String, RtspSession> activeSessions = new ConcurrentHashMap<>();

    public RtpSenderService(CameraStreamService cameraStreamService) {
        this.cameraStreamService = cameraStreamService;
    }

    /**
     * Start sending RTP frames for an RTSP session.
     * Runs on a background thread via @Async.
     *
     * @param rtspSession      The RTSP session to send frames to
     * @param cameraSessionId  The camera session to pull frames from
     */
    @Async("taskExecutor")
    public void startSending(RtspSession rtspSession, String cameraSessionId) {
        String rtspId = rtspSession.getSessionId();
        activeSessions.put(rtspId, rtspSession);
        log.info("[RTP {}] Sender started for camera session {}", rtspId, cameraSessionId);

        try {
            while (rtspSession.isPlaying()) {
                // Poll with 500ms timeout — loops back to check isPlaying()
                byte[] frame = cameraStreamService.pollFrame(cameraSessionId, 500);
                if (frame == null) continue;

                // Auto-detect JPEG dimensions from SOF0/SOF2 marker (0xFFC0/0xFFC2)
                // so the SDP/RTP headers carry the right width/height for VLC.
                if (rtspSession.getClientRtpPort() > 0) {
                    int[] dims = extractJpegDimensions(frame);
                    if (dims != null) {
                        rtspSession.setFrameDimensions(dims[0], dims[1]);
                    }
                }

                rtspSession.sendFrame(frame);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            activeSessions.remove(rtspId);
            log.info("[RTP {}] Sender stopped", rtspId);
        }
    }

    /** Stop sending for a given RTSP session ID. */
    public void stopSending(String rtspSessionId) {
        RtspSession session = activeSessions.get(rtspSessionId);
        if (session != null) {
            session.teardown();   // sets playing=false → sender loop exits
        }
    }

    /**
     * Parse JPEG SOF0 (0xFFC0) or SOF2 (0xFFC2) marker to extract
     * image dimensions. Returns [width, height] or null if not found.
     *
     * JPEG SOF segment layout:
     *   [0-1]  marker  0xFF 0xC0
     *   [2-3]  length  (big-endian)
     *   [4]    precision (bits per sample, usually 8)
     *   [5-6]  height  (big-endian)
     *   [7-8]  width   (big-endian)
     */
    private static int[] extractJpegDimensions(byte[] jpeg) {
        for (int i = 0; i < jpeg.length - 8; i++) {
            if ((jpeg[i] & 0xFF) == 0xFF) {
                int marker = jpeg[i + 1] & 0xFF;
                if (marker == 0xC0 || marker == 0xC2) {  // SOF0 or SOF2
                    int height = ((jpeg[i + 5] & 0xFF) << 8) | (jpeg[i + 6] & 0xFF);
                    int width  = ((jpeg[i + 7] & 0xFF) << 8) | (jpeg[i + 8] & 0xFF);
                    if (width > 0 && height > 0) {
                        return new int[]{width, height};
                    }
                }
            }
        }
        return null;
    }
}
