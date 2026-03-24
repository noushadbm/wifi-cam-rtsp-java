package com.p2pcamera.rtsp;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Packetizes raw JPEG frames into RTP packets per RFC 2435
 * (RTP Payload Format for JPEG-compressed Video).
 *
 * Each RTP packet:
 *  ┌──────────────────────────────────────┐
 *  │  RTP header       (12 bytes)         │  fixed
 *  │  JPEG RTP header   (8 bytes)         │  RFC 2435 §3.1
 *  │  JPEG data chunk  (up to MTU-20)     │
 *  └──────────────────────────────────────┘
 *
 * RTP header (RFC 3550):
 *  [0]   V=2, P=0, X=0, CC=0
 *  [1]   M=marker, PT=26 (JPEG)
 *  [2-3] sequence number
 *  [4-7] timestamp  (90 kHz clock)
 *  [8-11] SSRC
 *
 * RFC 2435 JPEG header (8 bytes):
 *  [0]    type-specific = 0
 *  [1-3]  fragment offset (big-endian 24-bit)
 *  [4]    type = 1  (JPEG/JFIF, no restart markers)
 *  [5]    Q    = 255 (Q-tables in-band for first packet, or 128 for high quality)
 *  [6]    width  / 8
 *  [7]    height / 8
 *
 * For simplicity we use type=1, Q=255 which tells the receiver to
 * use the Q-tables embedded in the JPEG stream itself (the camera
 * provides complete JFIF streams with DQT markers). VLC handles this correctly.
 */
public class RtpMjpegPacketizer {

    public static final int PAYLOAD_TYPE_JPEG = 26;
    public static final int RTP_HEADER_LEN    = 12;
    public static final int JPEG_HDR_LEN      =  8;
    public static final int OVERHEAD          = RTP_HEADER_LEN + JPEG_HDR_LEN;

    // Maximum RTP payload size (stay well under typical MTU of 1500)
    private static final int MAX_PAYLOAD = 1400;
    private static final int MAX_CHUNK   = MAX_PAYLOAD - JPEG_HDR_LEN;

    // 90 kHz RTP clock — standard for video
    private static final long RTP_CLOCK_HZ = 90_000;

    private final int    ssrc;
    private final AtomicInteger seq       = new AtomicInteger(0);

    // Tracks RTP timestamp: increments per frame based on wall clock
    private long firstFrameNanos = -1;

    public RtpMjpegPacketizer(int ssrc) {
        this.ssrc = ssrc;
    }

    /**
     * Packetize one JPEG frame into one or more RTP packets.
     *
     * @param jpegData  Raw JPEG bytes (complete JFIF frame including SOI/EOI)
     * @param width     Frame width  in pixels (0 = unknown, VLC will infer)
     * @param height    Frame height in pixels (0 = unknown)
     * @return          List of RTP packet byte arrays ready to send via UDP
     */
    public List<byte[]> packetize(byte[] jpegData, int width, int height) {
        List<byte[]> packets = new ArrayList<>();

        long nowNanos = System.nanoTime();
        if (firstFrameNanos < 0) firstFrameNanos = nowNanos;

        // RTP timestamp in 90 kHz ticks since session start
        long rtpTimestamp = (nowNanos - firstFrameNanos) * RTP_CLOCK_HZ / 1_000_000_000L;

        // Clamp dimensions to 8-pixel units as required by RFC 2435 §3.1
        // Value of 0 in the packet means "unknown / determined by decoder"
        int w8 = (width  > 0) ? Math.min((width  + 7) / 8, 255) : 0;
        int h8 = (height > 0) ? Math.min((height + 7) / 8, 255) : 0;

        int offset  = 0;
        int total   = jpegData.length;

        while (offset < total) {
            int chunkLen  = Math.min(MAX_CHUNK, total - offset);
            boolean last  = (offset + chunkLen >= total);
            int    seqNum = seq.getAndIncrement() & 0xFFFF;

            byte[] pkt = new byte[RTP_HEADER_LEN + JPEG_HDR_LEN + chunkLen];

            // ── RTP header ─────────────────────────────────────────────
            pkt[0]  = (byte) 0x80;                           // V=2, P=0, X=0, CC=0
            pkt[1]  = (byte) ((last ? 0x80 : 0x00) | PAYLOAD_TYPE_JPEG); // M + PT=26
            pkt[2]  = (byte) (seqNum >> 8);
            pkt[3]  = (byte) (seqNum & 0xFF);
            pkt[4]  = (byte) ((rtpTimestamp >> 24) & 0xFF);
            pkt[5]  = (byte) ((rtpTimestamp >> 16) & 0xFF);
            pkt[6]  = (byte) ((rtpTimestamp >>  8) & 0xFF);
            pkt[7]  = (byte) ( rtpTimestamp        & 0xFF);
            pkt[8]  = (byte) ((ssrc >> 24) & 0xFF);
            pkt[9]  = (byte) ((ssrc >> 16) & 0xFF);
            pkt[10] = (byte) ((ssrc >>  8) & 0xFF);
            pkt[11] = (byte) ( ssrc        & 0xFF);

            // ── RFC 2435 JPEG header ────────────────────────────────────
            pkt[12] = 0;                                     // type-specific
            pkt[13] = (byte) ((offset >> 16) & 0xFF);        // fragment offset (24-bit BE)
            pkt[14] = (byte) ((offset >>  8) & 0xFF);
            pkt[15] = (byte) ( offset        & 0xFF);
            pkt[16] = 1;                                     // type=1 (JFIF with Q-tables)
            pkt[17] = (byte) 255;                            // Q=255 → use in-stream DQT tables
            pkt[18] = (byte) w8;                             // width  / 8
            pkt[19] = (byte) h8;                             // height / 8

            // ── JPEG payload chunk ──────────────────────────────────────
            System.arraycopy(jpegData, offset, pkt, RTP_HEADER_LEN + JPEG_HDR_LEN, chunkLen);

            packets.add(pkt);
            offset += chunkLen;
        }

        return packets;
    }
}
