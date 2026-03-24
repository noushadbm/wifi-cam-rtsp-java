package com.p2pcamera.rtsp;

import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;

/**
 * Starts the RTSP server after the Spring application context is fully
 * initialized (all beans wired, @Value fields injected).
 *
 * Using ApplicationRunner instead of @PostConstruct ensures the RtspServer
 * starts after the embedded Tomcat is already up and the app is ready.
 */
@Component
public class RtspServerStartupRunner implements ApplicationRunner {

    private final RtspServer rtspServer;

    public RtspServerStartupRunner(RtspServer rtspServer) {
        this.rtspServer = rtspServer;
    }

    @Override
    public void run(ApplicationArguments args) throws Exception {
        rtspServer.start();
    }
}
