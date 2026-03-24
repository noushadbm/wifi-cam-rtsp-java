package com.p2pcamera.service;

import com.p2pcamera.model.StreamSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Async;
import org.springframework.stereotype.Component;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.*;
import java.util.*;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicInteger;

import static com.p2pcamera.service.P2PProtocolEngine.*;

/**
 * Executes the full P2P camera session on a background @Async thread.
 *
 * ── Protocol sequence (confirmed from log analysis) ─────────────────────
 *
 *  Client → Camera                     Camera → Client
 *  ───────────────────────────────────────────────────
 *  MSG_LAN_SEARCH (broadcast)
 *                                       MSG_PUNCH_PKT
 *  MSG_PUNCH_TO
 *  MSG_ALIVE
 *                                       MSG_ALIVE (→ we send MSG_ALIVE_ACK)
 *  CMD_CONNECT_USER (0x2010)
 *                                       CMD_CONNECT_USER_ACK (0x2011) + ticket
 *  CMD_VIDEO_PARAM_SET (0x1830)
 *                                       CMD_VIDEO_PARAM_ACK (0x1831)  ← must ACK
 *  CMD_START_VIDEO (0x1030)
 *                                       CMD_START_VIDEO_ACK (0x1031)  ← must ACK
 *                                       [video stream DRW data packets begin]
 *
 * The camera waits for DRW ACKs on EVERY command before proceeding.
 * In our original code we sent VideoParamSet + StartVideo and immediately
 * entered the receive loop without waiting for their ACKs. The camera
 * received the ACKs from the receive loop's control-packet handler, BUT
 * by that point we had already missed the window where it was ready to stream.
 *
 * The real fix: after sending VideoParamSet and StartVideo, explicitly wait
 * for both ACKs (0x1831 and 0x1031) before entering the stream loop.
 *
 * ── DRW control packet layout (confirmed from hex) ───────────────────────
 *
 *  Full UDP:
 *  [0]    0xF1            P2P_MAGIC
 *  [1]    0xD0            MSG_DRW
 *  [2-3]  len-4
 *  [4]    0xD1            DRW marker
 *  [5]    streamByte      0x00=control  0x01=data
 *  [6-7]  pktId           big-endian uint16
 *
 *  drwPayload = data[8..]:
 *  [0-1]  0x110a          START_CMD
 *  [2-3]  command         e.g. 0x1831 = VideoParamAck, 0x1031 = StartVideoAck
 *  [4-5]  u16Swap(len)
 *  [6-7]  ccDest
 *  [8-11] ticket
 *  [12..] encoded payload (if any)
 *
 *  Stream data packets (streamByte=0x01, drwPayload starts with FRAME_HEADER):
 *  [0-3]  {0x55,0xaa,0x15,0xa8}   stream_head_t magic
 *  [4]    streamType               0x03=JPEG  0x06=G.711
 *  [32..] JPEG / audio data
 */
@Component
public class StreamLoopExecutor {

    private static final Logger log = LoggerFactory.getLogger(StreamLoopExecutor.class);

    // Command ACK codes we need to wait for
    private static final int CMD_START_VIDEO_ACK  = 0x1031;
    private static final int CMD_VIDEO_PARAM_ACK  = 0x1831;

    private final P2PProtocolEngine engine;

    public StreamLoopExecutor(P2PProtocolEngine engine) {
        this.engine = engine;
    }

    @Async("taskExecutor")
    public void runStreamLoop(StreamSession session,
                              String username,
                              String password,
                              LinkedBlockingQueue<byte[]> frameQueue) {

        String sessionId = session.getSessionId();
        AtomicInteger commandId = new AtomicInteger(0);

        // ONE socket for the entire session — the camera learns our port from
        // the first LAN_SEARCH packet and streams back to that same port.
        try (DatagramSocket sock = new DatagramSocket()) {
            InetSocketAddress camAddr =
                    new InetSocketAddress(session.getDevice().address(),
                                          session.getDevice().port());

            log.info("[{}] Session socket opened on local port {}", sessionId,
                     sock.getLocalPort());

            // 1. Handshake — sends LAN_SEARCH from THIS socket so the camera
            //    learns our port and punches through to it.
            sock.setSoTimeout(2000);
            engine.doHandshake(sock, session.getDevice(), camAddr);

            // 2. Login
            sock.setSoTimeout(5000);
            byte[] ticket = engine.doLogin(sock, camAddr, username, password, commandId);
            if (ticket == null) {
                session.setError("Login failed — check username/password");
                return;
            }

            // 3. Send VideoParamSet + StartVideo, then wait for both ACKs.
            //    The camera will NOT start streaming until it receives DRW ACKs
            //    for both 0x1831 (VideoParamAck) and 0x1031 (StartVideoAck).
            sock.setSoTimeout(5000);
            send(sock, buildVideoParamSet(2, commandId.getAndIncrement(), ticket), camAddr);
            send(sock, buildStartVideo(commandId.getAndIncrement(), ticket), camAddr);
            log.info("[{}] VideoParamSet + StartVideo sent — waiting for ACKs", sessionId);

            if (!waitForStreamStart(sock, camAddr, sessionId)) {
                session.setError("Timed out waiting for VideoParamAck / StartVideoAck");
                return;
            }

            // 4. Camera confirmed stream start — enter receive loop
            sock.setSoTimeout(50);
            session.setStatus(StreamSession.Status.STREAMING);
            log.info("[{}] Stream confirmed — entering receive loop on port {}",
                     sessionId, sock.getLocalPort());

            receiveLoop(sock, camAddr, session, frameQueue);

        } catch (Exception e) {
            log.error("[{}] Stream error: {}", sessionId, e.getMessage(), e);
            session.setError(e.getMessage());
        } finally {
            session.setStatus(StreamSession.Status.STOPPED);
            log.info("[{}] Stream loop ended", sessionId);
        }
    }

    // ─────────────────────────────────────────────────────────────────────────
    //  Wait for VideoParamAck (0x1831) AND StartVideoAck (0x1031)
    //  before the camera begins streaming.
    // ─────────────────────────────────────────────────────────────────────────

    private boolean waitForStreamStart(DatagramSocket sock,
                                       InetSocketAddress camAddr,
                                       String sessionId) throws IOException {
        boolean gotVideoParamAck = false;
        boolean gotStartVideoAck = false;

        byte[] buf = new byte[4096];
        DatagramPacket pkt = new DatagramPacket(buf, buf.length);
        long deadline = System.currentTimeMillis() + 5000;

        while (System.currentTimeMillis() < deadline) {
            try {
                sock.receive(pkt);
            } catch (SocketTimeoutException e) {
                continue;
            }

            byte[] data = Arrays.copyOf(pkt.getData(), pkt.getLength());
            if (data.length < 8) continue;

            int msgType = data[1] & 0xff;

            if (msgType == MSG_ALIVE) {
                send(sock, createP2PMessage(MSG_ALIVE_ACK), camAddr);
                continue;
            }
            if (msgType == MSG_DRW_ACK) continue;
            if (msgType != MSG_DRW)     continue;

            int pktId      = ((data[6] & 0xff) << 8) | (data[7] & 0xff);
            int streamByte = data[5] & 0xff;
            byte[] drwPayload = Arrays.copyOfRange(data, 8, data.length);

            // ACK every DRW packet we receive here
            send(sock, makeDrwAck(streamByte, List.of(pktId)), camAddr);

            if (drwPayload.length < 4) continue;

            // cmd is at drwPayload[2..3]  (after START_CMD at [0..1])
            int cmd = ((drwPayload[2] & 0xff) << 8) | (drwPayload[3] & 0xff);
            log.info("[{}] waitForStreamStart: cmd=0x{} streamByte={}",
                     sessionId, Integer.toHexString(cmd), streamByte);

            if (cmd == CMD_VIDEO_PARAM_ACK) {
                gotVideoParamAck = true;
                log.info("[{}] VideoParamAck (0x1831) received ✓", sessionId);
            } else if (cmd == CMD_START_VIDEO_ACK) {
                gotStartVideoAck = true;
                log.info("[{}] StartVideoAck (0x1031) received ✓", sessionId);
            }

            if (gotVideoParamAck && gotStartVideoAck) {
                log.info("[{}] Both ACKs received — stream starting", sessionId);
                return true;
            }
        }

        log.warn("[{}] waitForStreamStart timed out: videoParamAck={} startVideoAck={}",
                 sessionId, gotVideoParamAck, gotStartVideoAck);
        return false;
    }

    // ─────────────────────────────────────────────────────────────────────────
    //  Main receive loop — runs once stream is confirmed active
    // ─────────────────────────────────────────────────────────────────────────

    private void receiveLoop(DatagramSocket sock,
                             InetSocketAddress camAddr,
                             StreamSession session,
                             LinkedBlockingQueue<byte[]> frameQueue) throws IOException {

        String sessionId = session.getSessionId();
        Set<String>   seenPktTypes      = new HashSet<>();
        List<Integer> pendingDataAcks    = new ArrayList<>();
        List<Integer> pendingControlAcks = new ArrayList<>();
        long lastAck   = System.currentTimeMillis();
        long lastAlive = System.currentTimeMillis();
        long lastLog   = System.currentTimeMillis();

        ByteArrayOutputStream currentJpeg = new ByteArrayOutputStream();
        boolean jpegStarted  = false;
        boolean firstDrwSeen = false;

        byte[] buf = new byte[65535];
        DatagramPacket pkt = new DatagramPacket(buf, buf.length);

        while (session.getStatus() == StreamSession.Status.STREAMING) {
            long now = System.currentTimeMillis();

            if (now - lastAlive > 500) {
                send(sock, createP2PMessage(MSG_ALIVE), camAddr);
                lastAlive = now;
            }
            if (now - lastAck > 10) {
                flushAcks(sock, camAddr, pendingDataAcks,    0x01);
                flushAcks(sock, camAddr, pendingControlAcks, 0x00);
                lastAck = now;
            }
            if (now - lastLog > 3000) {
                log.info("[{}] diag: udp={} drwData={} frameHdr={} jpegHdr={} cont={} unknown={} | frames={} audio={}",
                        sessionId,
                        session.getTotalUdpPkts(), session.getDrwDataPkts(),
                        session.getFrameHeaderHit(), session.getJpegHeaderHit(),
                        session.getContinuations(), session.getUnknownPkts(),
                        session.getFrameCount(), session.getAudioChunks());
                lastLog = now;
            }

            try {
                pkt.setLength(buf.length);
                sock.receive(pkt);
            } catch (SocketTimeoutException e) {
                continue;
            }

            byte[] data = Arrays.copyOf(pkt.getData(), pkt.getLength());
            session.incTotalUdp();
            if (data.length < 4) continue;

            int byte0 = data[0] & 0xff;
            int byte1 = data[1] & 0xff;

            // Log first occurrence of each packet type — useful for diagnosis
            String pktKey = String.format("%02x_%02x", byte0, byte1);
            if (seenPktTypes.add(pktKey)) {
                log.info("[{}] NEW pkt type byte0=0x{} byte1=0x{} len={} hex={}",
                        sessionId,
                        Integer.toHexString(byte0), Integer.toHexString(byte1),
                        data.length,
                        bytesToHex(Arrays.copyOf(data, Math.min(24, data.length))));
            }

            if (byte0 != P2P_MAGIC) continue;
            int msgType = byte1;

            if (msgType == MSG_ALIVE) {
                send(sock, createP2PMessage(MSG_ALIVE_ACK), camAddr);
                continue;
            }
            if (msgType == MSG_DRW_ACK) continue;
            if (msgType != MSG_DRW)     continue;
            if (data.length < 9)        continue;

            int pktId      = ((data[6] & 0xff) << 8) | (data[7] & 0xff);
            int streamByte = data[5] & 0xff;
            byte[] drwPayload = Arrays.copyOfRange(data, 8, data.length);

            // ── Control packet (streamByte=0x00) ───────────────────────────
            if (streamByte == 0x00) {
                pendingControlAcks.add(pktId);
                flushAcks(sock, camAddr, pendingControlAcks, 0x00);
                continue;
            }

            // ── Data packet (streamByte=0x01) ──────────────────────────────
            pendingDataAcks.add(pktId);
            session.incDrwData();
            if (drwPayload.length < 4) continue;

            // Capture first drwPayload hex for the /debug endpoint
            if (!firstDrwSeen) {
                firstDrwSeen = true;
                String hex = bytesToHex(Arrays.copyOf(drwPayload,
                             Math.min(64, drwPayload.length)));
                session.setFirstDrwPayloadHex(hex);
                log.info("[{}] FIRST data drwPayload len={} hex: {}",
                         sessionId, drwPayload.length, hex);
            }

            if (startsWith(drwPayload, FRAME_HEADER)) {
                session.incFrameHeaderHit();
                int streamType = drwPayload[4] & 0xff;

                if (streamType == STREAM_JPEG) {
                    if (jpegStarted && currentJpeg.size() > 0) {
                        publishFrame(frameQueue, currentJpeg.toByteArray(), session);
                    }
                    currentJpeg.reset();
                    if (drwPayload.length > 32) {
                        currentJpeg.write(drwPayload, 32, drwPayload.length - 32);
                    }
                    jpegStarted = true;

                } else if (streamType == STREAM_AUDIO) {
                    session.incrementAudioChunks();

                } else {
                    log.warn("[{}] unknown streamType=0x{}", sessionId,
                             Integer.toHexString(streamType));
                    session.incUnknown();
                }

            } else if (startsWith(drwPayload, JPEG_HEADER)) {
                session.incJpegHeaderHit();
                if (jpegStarted && currentJpeg.size() > 0) {
                    publishFrame(frameQueue, currentJpeg.toByteArray(), session);
                }
                currentJpeg.reset();
                currentJpeg.write(drwPayload);
                jpegStarted = true;

            } else if (jpegStarted) {
                session.incContinuations();
                currentJpeg.write(drwPayload);

            } else {
                session.incUnknown();
                if (session.getUnknownPkts() <= 5) {
                    log.warn("[{}] unrecognised data pkt len={} hex={}",
                            sessionId, drwPayload.length,
                            bytesToHex(Arrays.copyOf(drwPayload,
                                       Math.min(32, drwPayload.length))));
                }
            }
        }

        if (jpegStarted && currentJpeg.size() > 0) {
            publishFrame(frameQueue, currentJpeg.toByteArray(), session);
        }
        flushAcks(sock, camAddr, pendingDataAcks,    0x01);
        flushAcks(sock, camAddr, pendingControlAcks, 0x00);
    }

    // ─────────────────────────────────────────────────────────────────────────

    private void publishFrame(LinkedBlockingQueue<byte[]> queue,
                              byte[] frame, StreamSession session) {
        if (!queue.offer(frame)) {
            queue.poll();
            queue.offer(frame);
        }
        session.incrementFrameCount(frame.length);
    }

    private void flushAcks(DatagramSocket sock, InetSocketAddress camAddr,
                           List<Integer> pending, int streamByte) throws IOException {
        if (pending.isEmpty()) return;
        send(sock, makeDrwAck(streamByte, new ArrayList<>(pending)), camAddr);
        pending.clear();
    }

    static String bytesToHex(byte[] b) {
        StringBuilder sb = new StringBuilder();
        for (byte x : b) sb.append(String.format("%02x ", x & 0xff));
        return sb.toString().trim();
    }
}
