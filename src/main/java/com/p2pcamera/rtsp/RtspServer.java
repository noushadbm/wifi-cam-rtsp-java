package com.p2pcamera.rtsp;

import com.p2pcamera.service.CameraStreamService;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.http.*;
import io.netty.handler.codec.http.HttpRequestDecoder;
import io.netty.handler.codec.http.HttpObjectAggregator;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.net.InetAddress;

/**
 * Embedded RTSP/1.0 server built on Netty.
 *
 * Why Netty (not a raw ServerSocket)?
 *  - RTSP uses persistent TCP connections; Netty's NIO event loop handles
 *    many concurrent connections efficiently on a small thread pool.
 *  - We reuse Netty's HttpServerCodec since RTSP and HTTP/1.1 share the
 *    same wire format (start-line, headers, optional body). We only need
 *    to handle different method names (DESCRIBE, SETUP, PLAY, TEARDOWN).
 *
 * VLC connects to:  rtsp://host:8554/camera/{cameraSessionId}
 *
 * The RTSP state machine (OPTIONS→DESCRIBE→SETUP→PLAY→TEARDOWN) is
 * implemented in RtspServerHandler.
 */
@Component
public class RtspServer {

    private static final Logger log = LoggerFactory.getLogger(RtspServer.class);

    @Value("${rtsp.port:8554}")
    private int rtspPort;

    private final CameraStreamService cameraStreamService;
    private final RtpSenderService    rtpSenderService;

    private NioEventLoopGroup bossGroup;
    private NioEventLoopGroup workerGroup;
    private Channel           serverChannel;
    private RtspServerHandler sharedHandler;   // @Sharable — one instance for all channels

    public RtspServer(CameraStreamService cameraStreamService,
                      RtpSenderService rtpSenderService) {
        this.cameraStreamService = cameraStreamService;
        this.rtpSenderService    = rtpSenderService;
    }

    /**
     * Start the RTSP TCP server.
     * Called by RtspServerStartupRunner on application startup.
     */
    public void start() throws Exception {
        String host = InetAddress.getLocalHost().getHostAddress();
        log.info("Starting RTSP server on port {} (host={})", rtspPort, host);

        // Create the shared handler once — it's @Sharable and stateless per-channel
        sharedHandler = new RtspServerHandler(cameraStreamService, rtpSenderService,
                                              host, rtspPort);

        bossGroup   = new NioEventLoopGroup(1);
        workerGroup = new NioEventLoopGroup();

        ServerBootstrap bootstrap = new ServerBootstrap()
            .group(bossGroup, workerGroup)
            .channel(NioServerSocketChannel.class)
            .childHandler(new ChannelInitializer<SocketChannel>() {
                @Override
                protected void initChannel(SocketChannel ch) {
                    ChannelPipeline p = ch.pipeline();

                    // Decode incoming RTSP requests using HTTP/1.1 framing
                    // (RTSP/1.0 uses identical request framing to HTTP/1.1)
                    p.addLast(new HttpRequestDecoder(4096, 8192, 8192));

                    // Aggregate multi-chunk requests into a single FullHttpRequest
                    p.addLast(new HttpObjectAggregator(65536));

                    // Custom encoder: writes "RTSP/1.0 200 OK" not "HTTP/1.1 200 OK"
                    p.addLast(new RtspResponseEncoder());

                    // @Sharable handler — session state is in a shared static map
                    p.addLast(sharedHandler);
                }
            })
            .option(ChannelOption.SO_BACKLOG, 10)
            .childOption(ChannelOption.SO_KEEPALIVE, true)
            .childOption(ChannelOption.TCP_NODELAY, true);

        serverChannel = bootstrap.bind(rtspPort).sync().channel();
        log.info("RTSP server listening on rtsp://{}:{}/camera/<sessionId>", host, rtspPort);
        log.info("VLC URL: rtsp://{}:{}/camera/<sessionId>", host, rtspPort);
    }

    @PreDestroy
    public void stop() {
        log.info("Stopping RTSP server...");
        if (serverChannel != null) serverChannel.close();
        if (workerGroup   != null) workerGroup.shutdownGracefully();
        if (bossGroup     != null) bossGroup.shutdownGracefully();
    }
}
