package com.p2pcamera.rtsp;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.MessageToByteEncoder;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpHeaderNames;

import java.nio.charset.StandardCharsets;
import java.util.Map;

/**
 * Encodes FullHttpResponse objects as RTSP/1.0 response messages.
 *
 * Netty's built-in HttpResponseEncoder writes "HTTP/1.1 200 OK\r\n..."
 * but VLC (and all RTSP clients) require "RTSP/1.0 200 OK\r\n...".
 *
 * This encoder replaces the HttpResponseEncoder in the pipeline and
 * writes the response with the correct "RTSP/1.0" version string.
 */
public class RtspResponseEncoder extends MessageToByteEncoder<FullHttpResponse> {

    @Override
    protected void encode(ChannelHandlerContext ctx, FullHttpResponse msg,
                          ByteBuf out) throws Exception {
        StringBuilder sb = new StringBuilder();

        // Status line: RTSP/1.0 <code> <reason>
        sb.append("RTSP/1.0 ")
          .append(msg.status().code())
          .append(' ')
          .append(msg.status().reasonPhrase())
          .append("\r\n");

        // Headers
        for (Map.Entry<String, String> entry : msg.headers()) {
            sb.append(entry.getKey())
              .append(": ")
              .append(entry.getValue())
              .append("\r\n");
        }
        sb.append("\r\n");

        // Write header
        out.writeBytes(sb.toString().getBytes(StandardCharsets.US_ASCII));

        // Write body (if any)
        ByteBuf content = msg.content();
        if (content != null && content.isReadable()) {
            out.writeBytes(content);
        }
    }
}
