package com.p2pcamera.model;

import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.util.Arrays;

/**
 * Represents a discovered P2P camera on the LAN.
 * Mirrors the Device record from the original P2PCamera.java.
 */
public record Device(
        String prefix,
        long serial,
        String checkCode,
        String uid,
        InetAddress address,
        int port
) {
    /**
     * Parse a Device from a raw MSG_PUNCH_PKT UDP payload.
     * Layout (from reverse engineering):
     *   [4..11]  prefix (8 bytes, null-padded)
     *   [12..15] serial (4 bytes, big-endian uint32)
     *   [16..21] checkCode (6 bytes, null-padded)
     */
    public static Device fromPunchPkt(byte[] buf, InetAddress addr, int port) {
        String prefix    = new String(buf, 4, 8).stripTrailing().replace("\0", "");
        long   serial    = ByteBuffer.wrap(buf, 12, 4).getInt() & 0xFFFFFFFFL;
        String checkCode = new String(buf, 16, 6).stripTrailing().replace("\0", "");
        String uid       = "%s-%06d-%s".formatted(prefix, serial, checkCode);
        return new Device(prefix, serial, checkCode, uid, addr, port);
    }

    /** Human-readable address string for display. */
    public String addressString() {
        return address.getHostAddress();
    }

    /** DTO-friendly representation for JSON responses. */
    public DeviceDto toDto() {
        return new DeviceDto(uid, prefix, serial, checkCode, addressString(), port);
    }

    public record DeviceDto(
            String uid,
            String prefix,
            long serial,
            String checkCode,
            String address,
            int port
    ) {}
}
