/*
 * Copyright 2026 The Netty Project
 *
 * The Netty Project licenses this file to you under the Apache License, version 2.0 (the
 * "License"); you may not use this file except in compliance with the License. You may obtain a
 * copy of the License at:
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed under the License
 * is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
 * or implied. See the License for the specific language governing permissions and limitations under
 * the License.
 */
package io.netty.handler.codec.http2;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpHeaderValues;
import io.netty.util.CharsetUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.GZIPOutputStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

/**
 * Tests that the decompressed buffers produced by {@link DelegatingDecompressorFrameListener} are always released,
 * even if the delegate listener or the flow controller fails while processing them.
 */
public class DelegatingDecompressorFrameListenerTest {
    private static final int STREAM_ID = 3;
    private static final String TEXT =
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaabbbbbbbbbbbbbbbbbbbbbbbbbbbbbccccccccccccccccccccccc";

    private EmbeddedChannel channel;
    private ChannelHandlerContext ctx;
    private Http2Connection connection;
    private final List<ByteBuf> received = new ArrayList<ByteBuf>();

    @BeforeEach
    public void setUp() throws Http2Exception {
        channel = new EmbeddedChannel(new ChannelInboundHandlerAdapter());
        ctx = channel.pipeline().firstContext();
        connection = new DefaultHttp2Connection(true);
        connection.local().flowController(new DefaultHttp2LocalFlowController(connection));
        connection.remote().createStream(STREAM_ID, false);
    }

    @AfterEach
    public void tearDown() {
        try {
            Http2Stream stream = connection.stream(STREAM_ID);
            if (stream != null) {
                // Closing the stream removes it and cleans up the decompressor.
                stream.close();
            }
        } finally {
            // Avoid leaking in case the buffer was not released by the code under test.
            for (ByteBuf buf : received) {
                if (buf.refCnt() > 0) {
                    buf.release(buf.refCnt());
                }
            }
            received.clear();
            channel.finishAndReleaseAll();
        }
    }

    @Test
    public void testDecompressedBufferReleasedWhenListenerThrows() throws Exception {
        Http2FrameListener delegate = new Http2FrameAdapter() {
            @Override
            public int onDataRead(ChannelHandlerContext ctx, int streamId, ByteBuf data, int padding,
                                  boolean endOfStream) {
                if (data.isReadable()) {
                    received.add(data);
                    throw new IllegalStateException("listener failure");
                }
                return padding;
            }
        };
        assertDecompressedBufferReleased(delegate);
    }

    @Test
    public void testDecompressedBufferReleasedWhenConsumeBytesFails() throws Exception {
        Http2FrameListener delegate = new Http2FrameAdapter() {
            @Override
            public int onDataRead(ChannelHandlerContext ctx, int streamId, ByteBuf data, int padding,
                                  boolean endOfStream) {
                if (data.isReadable()) {
                    received.add(data);
                    // Return more bytes than were decompressed, which makes returning them to flow control fail.
                    return data.readableBytes() + padding + 1024;
                }
                return padding;
            }
        };
        assertDecompressedBufferReleased(delegate);
    }

    /**
     * A remote peer that keeps sending {@code DATA} frames for a stream whose decompressor was closed
     * already must not be able to leak the {@link ByteBuf} of each of these frames. Before the fix the
     * buffer was retained before {@link EmbeddedChannel#writeInbound(Object...)} detected the closed
     * channel, and the extra reference was never given back.
     */
    @Test
    public void testDataFrameAfterDecompressorWasClosedDoesNotLeak() throws Exception {
        // Set the flow controller before the listener wraps it.
        connection.local().flowController(mock(Http2LocalFlowController.class));
        final DelegatingDecompressorFrameListener listener =
                new DelegatingDecompressorFrameListener(connection, new Http2FrameAdapter(), 0);
        Http2Headers headers = new DefaultHttp2Headers()
                .set(HttpHeaderNames.CONTENT_ENCODING, HttpHeaderValues.GZIP);
        listener.onHeadersRead(ctx, STREAM_ID, headers, 0, false);

        // Terminating the stream will finish() (and so close) the EmbeddedChannel that is used for
        // the decompression, while the stream itself is still known by the connection.
        ByteBuf data = Unpooled.wrappedBuffer(gzip("hello"));
        try {
            listener.onDataRead(ctx, STREAM_ID, data, 0, true);
        } finally {
            assertTrue(data.release());
        }

        // Now "keep sending" DATA for the very same stream.
        final ByteBuf leakCandidate = Unpooled.wrappedBuffer(gzip("world"));
        assertThrows(Http2Exception.class, new Executable() {
            @Override
            public void execute() throws Throwable {
                listener.onDataRead(ctx, STREAM_ID, leakCandidate, 0, false);
            }
        });
        // The frame reader owns exactly one reference; if the listener retained the buffer without
        // handing the reference over to the decompressor pipeline the refCnt would be 2 by now and
        // the release below would not free the (direct) memory.
        assertEquals(1, leakCandidate.refCnt());
        assertTrue(leakCandidate.release());
        assertEquals(0, leakCandidate.refCnt());
    }

    private void assertDecompressedBufferReleased(Http2FrameListener delegate) throws Exception {
        final DelegatingDecompressorFrameListener listener =
                new DelegatingDecompressorFrameListener(connection, delegate, 0);
        Http2Headers headers = new DefaultHttp2Headers()
                .set(HttpHeaderNames.CONTENT_ENCODING, HttpHeaderValues.GZIP);
        listener.onHeadersRead(ctx, STREAM_ID, headers, 0, false);

        final ByteBuf data = Unpooled.wrappedBuffer(gzip(TEXT));
        try {
            assertThrows(Http2Exception.class, new Executable() {
                @Override
                public void execute() throws Throwable {
                    listener.onDataRead(ctx, STREAM_ID, data, 0, false);
                }
            });
        } finally {
            data.release();
        }

        // The decompressor may hand the decompressed content to the listener in several chunks,
        // every one of them must have been released.
        assertFalse(received.isEmpty());
        for (ByteBuf buf : received) {
            assertEquals(0, buf.refCnt());
        }
    }

    private static byte[] gzip(String text) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        GZIPOutputStream gzip = new GZIPOutputStream(out);
        try {
            gzip.write(text.getBytes(CharsetUtil.UTF_8));
        } finally {
            gzip.close();
        }
        return out.toByteArray();
    }
}
