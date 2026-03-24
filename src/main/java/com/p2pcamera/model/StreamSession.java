package com.p2pcamera.model;

import java.time.Instant;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Tracks the state of an active camera streaming session.
 * Also exposes raw packet counters to help diagnose protocol issues.
 */
public class StreamSession {

    public enum Status { CONNECTING, STREAMING, STOPPED, ERROR }

    private final String sessionId;
    private final Device device;
    private volatile Status status;
    private volatile String errorMessage;
    private final Instant startedAt;

    // Payload counters
    private final AtomicLong frameCount    = new AtomicLong();
    private final AtomicLong audioChunks   = new AtomicLong();
    private final AtomicLong videoBytes    = new AtomicLong();

    // Raw packet diagnostic counters (updated by StreamLoopExecutor)
    private final AtomicLong totalUdpPkts   = new AtomicLong();
    private final AtomicLong drwDataPkts    = new AtomicLong();
    private final AtomicLong frameHeaderHit = new AtomicLong();
    private final AtomicLong jpegHeaderHit  = new AtomicLong();
    private final AtomicLong continuations  = new AtomicLong();
    private final AtomicLong unknownPkts    = new AtomicLong();

    // Last raw hex of first drwPayload seen (for layout diagnosis)
    private volatile String firstDrwPayloadHex = "";

    public StreamSession(String sessionId, Device device) {
        this.sessionId = sessionId;
        this.device    = device;
        this.status    = Status.CONNECTING;
        this.startedAt = Instant.now();
    }

    // ── Accessors ──────────────────────────────────────────────────────────

    public String  getSessionId()         { return sessionId; }
    public Device  getDevice()            { return device; }
    public Status  getStatus()            { return status; }
    public String  getErrorMessage()      { return errorMessage; }
    public Instant getStartedAt()         { return startedAt; }
    public long    getFrameCount()        { return frameCount.get(); }
    public long    getAudioChunks()       { return audioChunks.get(); }
    public long    getVideoBytes()        { return videoBytes.get(); }
    public long    getTotalUdpPkts()      { return totalUdpPkts.get(); }
    public long    getDrwDataPkts()       { return drwDataPkts.get(); }
    public long    getFrameHeaderHit()    { return frameHeaderHit.get(); }
    public long    getJpegHeaderHit()     { return jpegHeaderHit.get(); }
    public long    getContinuations()     { return continuations.get(); }
    public long    getUnknownPkts()       { return unknownPkts.get(); }
    public String  getFirstDrwPayloadHex(){ return firstDrwPayloadHex; }

    public void setStatus(Status status)              { this.status = status; }
    public void setError(String msg)                  { this.errorMessage = msg; this.status = Status.ERROR; }
    public void setFirstDrwPayloadHex(String hex)     { this.firstDrwPayloadHex = hex; }

    public void incrementFrameCount(long bytes)  { frameCount.incrementAndGet(); videoBytes.addAndGet(bytes); }
    public void incrementAudioChunks()           { audioChunks.incrementAndGet(); }
    public void incTotalUdp()                    { totalUdpPkts.incrementAndGet(); }
    public void incDrwData()                     { drwDataPkts.incrementAndGet(); }
    public void incFrameHeaderHit()              { frameHeaderHit.incrementAndGet(); }
    public void incJpegHeaderHit()               { jpegHeaderHit.incrementAndGet(); }
    public void incContinuations()               { continuations.incrementAndGet(); }
    public void incUnknown()                     { unknownPkts.incrementAndGet(); }
}
