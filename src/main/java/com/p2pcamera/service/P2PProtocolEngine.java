package com.p2pcamera.service;

import com.p2pcamera.model.Device;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.net.*;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Low-level PPPP/CS2 protocol engine.
 *
 * Extracted from the original P2PCamera.java and adapted for Spring Boot:
 * - Stateless packet builders (static methods)
 * - Stateful per-session fields (ticket, commandId) are passed/returned explicitly
 * - No file I/O; callers receive raw JPEG frame bytes via a callback
 *
 * Protocol reference (from reverse engineering):
 *   MSG_LAN_SEARCH → PunchPkt → P2PRdy → ConnectUser → ConnectUserAck (ticket)
 *   → VideoParamSet → StartVideo → MJPEG + G.711 audio stream
 */
@Component
public class P2PProtocolEngine {

    private static final Logger log = LoggerFactory.getLogger(P2PProtocolEngine.class);

    // ── PPPP message types ─────────────────────────────────────────────────
    public static final int MSG_LAN_SEARCH     = 0x30;
    public static final int MSG_LAN_SEARCH_EXT = 0x32;
    public static final int MSG_PUNCH_PKT      = 0x41;
    public static final int MSG_PUNCH_TO       = 0x42;
    public static final int MSG_ALIVE          = 0xE0;
    public static final int MSG_ALIVE_ACK      = 0xE1;
    public static final int MSG_DRW            = 0xD0;
    public static final int MSG_DRW_ACK        = 0xD1;
    public static final int MSG_CLOSE          = 0xF0;
    public static final int P2P_MAGIC          = 0xF1;

    // ── Control commands ───────────────────────────────────────────────────
    public static final int CMD_CONNECT_USER     = 0x2010;
    public static final int CMD_CONNECT_USER_ACK = 0x2011;
    public static final int CMD_START_VIDEO      = 0x1030;
    public static final int CMD_VIDEO_PARAM_SET  = 0x1830;

    // ── ccDest routing table ───────────────────────────────────────────────
    private static final Map<Integer, Integer> CC_DEST = Map.of(
        CMD_CONNECT_USER,    0xff00,
        CMD_VIDEO_PARAM_SET, 0x0000,
        CMD_START_VIDEO,     0x0000
    );

    public static final int    START_CMD    = 0x110a;
    public static final int    P2P_LAN_PORT = 32108;
    public static final String BROADCAST_IP = "255.255.255.255";

    // ── Stream identifiers ─────────────────────────────────────────────────
    public static final int    STREAM_JPEG  = 0x03;
    public static final int    STREAM_AUDIO = 0x06;
    public static final byte[] FRAME_HEADER = {0x55, (byte) 0xaa, 0x15, (byte) 0xa8};
    public static final byte[] JPEG_HEADER  = {(byte) 0xff, (byte) 0xd8, (byte) 0xff};

    // ═══════════════════════════════════════════════════════════════════════
    //  Packet builders (stateless — all inputs explicit)
    // ═══════════════════════════════════════════════════════════════════════

    /** Build a basic 4-byte PPPP packet with optional payload. */
    public static byte[] createP2PMessage(int type, byte[] payload) {
        int len = (payload != null) ? payload.length : 0;
        byte[] buf = new byte[4 + len];
        buf[0] = (byte) P2P_MAGIC;
        buf[1] = (byte) type;
        buf[2] = (byte) (len >> 8);
        buf[3] = (byte) (len & 0xff);
        if (payload != null) System.arraycopy(payload, 0, buf, 4, len);
        return buf;
    }

    public static byte[] createP2PMessage(int type) {
        return createP2PMessage(type, null);
    }

    /**
     * Build a control DRW packet — mirrors makeDataReadWrite from impl.ts.
     *
     * @param command          Protocol command ID (e.g. CMD_CONNECT_USER)
     * @param data             Raw command payload (may be null)
     * @param commandId        Current outgoing command counter value
     * @param ticket           4-byte session ticket (zeros before login)
     */
    public static byte[] makeDataReadWrite(int command, byte[] data,
                                           int commandId, byte[] ticket) {
        final int DRW_HEADER_LEN = 0x10;
        final int TOKEN_LEN      = 0x4;

        byte[] encoded = null;
        if (data != null && data.length > 4) {
            encoded = xqBytesEnc(data.clone(), data.length, 4);
        }

        int encodedLen = (encoded != null) ? encoded.length : 0;
        int payloadLen = TOKEN_LEN + encodedLen;
        int pktLen     = DRW_HEADER_LEN + payloadLen;

        byte[] buf = new byte[pktLen];
        ByteBuffer bb = ByteBuffer.wrap(buf).order(ByteOrder.BIG_ENDIAN);

        bb.putShort((short) 0xF1D0);
        bb.putShort((short) (pktLen - 4));
        bb.put((byte) 0xD1);
        bb.put((byte) 0x00);
        bb.putShort((short) commandId);
        bb.putShort((short) START_CMD);
        bb.putShort((short) command);
        bb.putShort((short) u16Swap(payloadLen));
        bb.putShort((short) (int) CC_DEST.getOrDefault(command, 0x0000));
        bb.put(ticket, 0, 4);

        if (encoded != null) bb.put(encoded);

        return buf;
    }

    /**
     * Build a batched DRW ACK packet for multiple packet IDs.
     */
    public static byte[] makeDrwAck(int streamByte, List<Integer> pktIds) {
        int itemCount = pktIds.size();
        int replyLen  = itemCount * 2 + 4;
        byte[] buf    = new byte[8 + itemCount * 2];
        ByteBuffer bb = ByteBuffer.wrap(buf).order(ByteOrder.BIG_ENDIAN);
        bb.putShort((short) 0xF1D1);
        bb.putShort((short) replyLen);
        bb.put((byte) 0xD2);
        bb.put((byte) streamByte);
        bb.putShort((short) itemCount);
        for (int id : pktIds) bb.putShort((short) id);
        return buf;
    }

    // ── High-level command builders ────────────────────────────────────────

    /**
     * Build a ConnectUser (login) packet.
     * Payload: username(32 bytes) + password(128 bytes), XqBytesEnc'd.
     */
    public static byte[] buildConnectUser(String username, String password,
                                          int commandId, byte[] ticket) {
        byte[] buf     = new byte[0x20 + 0x80];
        byte[] uBytes  = username.getBytes();
        byte[] pBytes  = password.getBytes();
        System.arraycopy(uBytes, 0, buf, 0,    Math.min(uBytes.length, 0x20));
        System.arraycopy(pBytes, 0, buf, 0x20, Math.min(pBytes.length, 0x80));
        return makeDataReadWrite(CMD_CONNECT_USER, buf, commandId, ticket);
    }

    /**
     * Build a VideoParamSet packet (resolution before stream start).
     * resolution: 1=320×240  2=640×480  3/4=higher modes
     */
    public static byte[] buildVideoParamSet(int resolution, int commandId, byte[] ticket) {
        Map<Integer, byte[]> resMap = Map.of(
            1, new byte[]{1, 0, 0, 0, 0, 0, 0, 0},
            2, new byte[]{1, 0, 0, 0, 2, 0, 0, 0},
            3, new byte[]{1, 0, 0, 0, 3, 0, 0, 0},
            4, new byte[]{1, 0, 0, 0, 4, 0, 0, 0}
        );
        return makeDataReadWrite(CMD_VIDEO_PARAM_SET,
               resMap.getOrDefault(resolution, resMap.get(2)),
               commandId, ticket);
    }

    /** Build a StartVideo packet. */
    public static byte[] buildStartVideo(int commandId, byte[] ticket) {
        return makeDataReadWrite(CMD_START_VIDEO, null, commandId, ticket);
    }

    // ── LAN Discovery ──────────────────────────────────────────────────────

    /**
     * Broadcast LAN search and collect responding P2P cameras.
     *
     * @param timeoutMs  How long to wait for responses (ms)
     */
    public List<Device> discoverDevices(int timeoutMs) throws IOException {
        List<Device> devices = new ArrayList<>();
        Set<String>  seen    = new HashSet<>();

        try (DatagramSocket sock = new DatagramSocket()) {
            sock.setBroadcast(true);
            sock.setSoTimeout(timeoutMs);

            InetAddress broadcast = InetAddress.getByName(BROADCAST_IP);
            byte[] search    = createP2PMessage(MSG_LAN_SEARCH);
            byte[] searchExt = createP2PMessage(MSG_LAN_SEARCH_EXT);

            sock.send(new DatagramPacket(search,    search.length,    broadcast, P2P_LAN_PORT));
            sock.send(new DatagramPacket(searchExt, searchExt.length, broadcast, P2P_LAN_PORT));

            byte[] buf = new byte[1024];
            DatagramPacket pkt = new DatagramPacket(buf, buf.length);

            while (true) {
                try {
                    sock.receive(pkt);
                    byte[] data = Arrays.copyOf(pkt.getData(), pkt.getLength());
                    if (data.length >= 22
                            && (data[0] & 0xff) == P2P_MAGIC
                            && (data[1] & 0xff) == MSG_PUNCH_PKT) {

                        Device dev = Device.fromPunchPkt(data, pkt.getAddress(), pkt.getPort());
                        if (seen.add(dev.uid())) {
                            devices.add(dev);
                            log.info("Discovered camera: {} at {}", dev.uid(), dev.addressString());
                        }
                    }
                } catch (SocketTimeoutException e) {
                    break;
                }
            }
        }
        return devices;
    }

    // ── Handshake ──────────────────────────────────────────────────────────

    /**
     * Perform the PPPP handshake: LanSearch → PunchTo → ALIVE exchange.
     * The socket is left ready for login after this returns.
     */
    public void doHandshake(DatagramSocket sock, Device device,
                            InetSocketAddress camAddr) throws IOException {
        sock.setBroadcast(true);
        byte[] lanSearch = createP2PMessage(MSG_LAN_SEARCH);
        InetAddress broadcast = InetAddress.getByName(BROADCAST_IP);
        send(sock, lanSearch, new InetSocketAddress(broadcast, P2P_LAN_PORT));

        // Wait for the camera's punch reply (best-effort)
        byte[] buf = new byte[1024];
        DatagramPacket pkt = new DatagramPacket(buf, buf.length);
        try {
            sock.receive(pkt);
            log.debug("Punch reply received from {}", pkt.getAddress());
        } catch (SocketTimeoutException e) {
            log.warn("No punch reply received — continuing anyway");
        }
        sock.setBroadcast(false);

        // Send PunchTo with device UID payload
        byte[] punchPayload = buildPunchPayload(device);
        send(sock, createP2PMessage(MSG_PUNCH_TO, punchPayload), camAddr);

        // ALIVE handshake
        send(sock, createP2PMessage(MSG_ALIVE), camAddr);
        long deadline = System.currentTimeMillis() + 2000;
        while (System.currentTimeMillis() < deadline) {
            try {
                sock.receive(pkt);
                byte[] data = Arrays.copyOf(pkt.getData(), pkt.getLength());
                if ((data[1] & 0xff) == MSG_ALIVE) {
                    send(sock, createP2PMessage(MSG_ALIVE_ACK), camAddr);
                }
            } catch (SocketTimeoutException e) {
                break;
            }
        }
        log.info("Handshake complete with {}", device.uid());
    }

    private static byte[] buildPunchPayload(Device device) {
        byte[] payload = new byte[20];
        byte[] prefix  = device.prefix().getBytes();
        byte[] check   = device.checkCode().getBytes();
        System.arraycopy(prefix, 0, payload, 0,  Math.min(prefix.length, 8));
        ByteBuffer.wrap(payload, 8, 4).order(ByteOrder.BIG_ENDIAN)
                  .putInt((int) device.serial());
        System.arraycopy(check, 0, payload, 12, Math.min(check.length, 8));
        return payload;
    }

    // ── Login ──────────────────────────────────────────────────────────────

    /**
     * Send login and wait for CMD_CONNECT_USER_ACK.
     *
     * @param commandIdHolder mutable holder — value is incremented on use
     * @return 4-byte session ticket, or null on failure
     */
    public byte[] doLogin(DatagramSocket sock, InetSocketAddress camAddr,
                          String username, String password,
                          AtomicInteger commandIdHolder) throws IOException {

        byte[] ticket = new byte[4];
        byte[] loginPkt = buildConnectUser(username, password,
                                           commandIdHolder.getAndIncrement(), ticket);
        send(sock, loginPkt, camAddr);
        log.info("ConnectUser sent to {}", camAddr);

        byte[] buf = new byte[4096];
        DatagramPacket pkt = new DatagramPacket(buf, buf.length);
        long deadline = System.currentTimeMillis() + 5000;

        while (System.currentTimeMillis() < deadline) {
            try {
                sock.receive(pkt);
                byte[] data = Arrays.copyOf(pkt.getData(), pkt.getLength());
                int msgType = data[1] & 0xff;

                if (msgType == MSG_ALIVE) {
                    send(sock, createP2PMessage(MSG_ALIVE_ACK), camAddr);
                    continue;
                }
                if (msgType != MSG_DRW) continue;

                int pktId      = ((data[6] & 0xff) << 8) | (data[7] & 0xff);
                int streamByte = data[5] & 0xff;
                byte[] drwPayload = Arrays.copyOfRange(data, 8, data.length);
                int cmd = ((drwPayload[2] & 0xff) << 8) | (drwPayload[3] & 0xff);

                send(sock, makeDrwAck(streamByte, List.of(pktId)), camAddr);

                if (cmd == CMD_CONNECT_USER_ACK) {
                    int rawPayloadLen = ((drwPayload[4] & 0xff) << 8) | (drwPayload[5] & 0xff);
                    int payloadLen    = u16Swap(rawPayloadLen);
                    int encLen        = payloadLen - 4;
                    if (data.length >= 20 + encLen && encLen > 0) {
                        byte[] encoded = Arrays.copyOfRange(data, 20, 20 + encLen);
                        byte[] decoded = xqBytesDec(encoded, encLen, 4);
                        ticket = Arrays.copyOfRange(decoded, 4, 8);
                    }
                    log.info("Login OK — ticket={}", bytesToHex(ticket));
                    return ticket;
                }
            } catch (SocketTimeoutException e) {
                break;
            }
        }
        log.error("Login failed for {}", camAddr);
        return null;
    }

    // ── Utility ────────────────────────────────────────────────────────────

    public static void send(DatagramSocket sock, byte[] data,
                            InetSocketAddress addr) throws IOException {
        sock.send(new DatagramPacket(data, data.length, addr));
    }

    /** XqBytesEnc: XOR with 0x01, then rotate LEFT by `rotate` bytes. */
    public static byte[] xqBytesEnc(byte[] data, int length, int rotate) {
        byte[] xored  = new byte[length];
        for (int i = 0; i < length; i++) xored[i] = (byte) (data[i] ^ 1);
        byte[] result = new byte[length];
        for (int i = 0; i < length - rotate; i++) result[i] = xored[i + rotate];
        for (int i = 0; i < rotate; i++) result[length - rotate + i] = xored[i];
        return result;
    }

    /** XqBytesDec: XOR with 0x01, then rotate RIGHT by `rotate` bytes. */
    public static byte[] xqBytesDec(byte[] data, int length, int rotate) {
        byte[] xored  = new byte[length];
        for (int i = 0; i < length; i++) xored[i] = (byte) (data[i] ^ 1);
        byte[] result = new byte[length];
        for (int i = rotate; i < length; i++) result[i] = xored[i - rotate];
        for (int i = 0; i < rotate; i++) result[i] = xored[length - rotate + i];
        return result;
    }

    /** Swap bytes of a 16-bit value. */
    public static int u16Swap(int v) {
        return ((v & 0xff) << 8) | ((v >> 8) & 0xff);
    }

    public static boolean startsWith(byte[] data, byte[] prefix) {
        if (data.length < prefix.length) return false;
        for (int i = 0; i < prefix.length; i++) {
            if (data[i] != prefix[i]) return false;
        }
        return true;
    }

    public static String bytesToHex(byte[] b) {
        StringBuilder sb = new StringBuilder();
        for (byte x : b) sb.append("%02x".formatted(x & 0xff));
        return sb.toString();
    }
}
