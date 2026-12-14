/*
 * Copyright 2019 The Netty Project
 *
 * The Netty Project licenses this file to you under the Apache License,
 * version 2.0 (the "License"); you may not use this file except in compliance
 * with the License. You may obtain a copy of the License at:
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations
 * under the License.
 */
package io.netty.handler.codec.http;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.compression.Brotli;
import io.netty.handler.codec.compression.BrotliEncoder;
import io.netty.handler.codec.compression.DecompressionException;
import io.netty.handler.codec.compression.SnappyFrameEncoder;
import io.netty.handler.codec.compression.ZlibCodecFactory;
import io.netty.handler.codec.compression.ZlibWrapper;
import io.netty.util.ReferenceCountUtil;
import io.netty.util.internal.PlatformDependent;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIf;
import org.junit.jupiter.api.function.Executable;

import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class HttpContentDecompressorTest {

    /**
     * Size of the plaintext hidden inside the compressed "bomb" bodies used below. All zeros, so it
     * compresses down to a couple of hundred bytes with both snappy and brotli.
     */
    private static final int BOMB_SIZE = 512 * 1024;

    /**
     * Decompression ceiling used by the bounded tests: deliberately 8x smaller than {@link #BOMB_SIZE}.
     */
    private static final int MAX_ALLOCATION = 64 * 1024;

    static boolean isNotSupported() {
        return PlatformDependent.isOsx() && "aarch_64".equals(PlatformDependent.normalizedArch());
    }

    // See https://github.com/netty/netty/issues/8915.
    @Test
    public void testInvokeReadWhenNotProduceMessage() {
        final AtomicInteger readCalled = new AtomicInteger();
        EmbeddedChannel channel = new EmbeddedChannel(new ChannelOutboundHandlerAdapter() {
            @Override
            public void read(ChannelHandlerContext ctx) {
                readCalled.incrementAndGet();
                ctx.read();
            }
        }, new HttpContentDecompressor(), new ChannelInboundHandlerAdapter() {
            @Override
            public void channelRead(ChannelHandlerContext ctx, Object msg) {
                ctx.fireChannelRead(msg);
                ctx.read();
            }
        });

        channel.config().setAutoRead(false);

        readCalled.set(0);
        HttpResponse response = new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK);
        response.headers().set(HttpHeaderNames.CONTENT_ENCODING, "gzip");
        response.headers().set(HttpHeaderNames.CONTENT_TYPE, "application/json;charset=UTF-8");
        response.headers().set(HttpHeaderNames.TRANSFER_ENCODING, HttpHeaderValues.CHUNKED);

        assertTrue(channel.writeInbound(response));

        // we triggered read explicitly
        assertEquals(1, readCalled.get());

        assertTrue(channel.readInbound() instanceof HttpResponse);

        assertFalse(channel.writeInbound(new DefaultHttpContent(Unpooled.EMPTY_BUFFER)));

        // read was triggered by the HttpContentDecompressor itself as it did not produce any message to the next
        // inbound handler.
        assertEquals(2, readCalled.get());
        assertFalse(channel.finishAndReleaseAll());
    }

    // See CVE-2026-42587.
    @Test
    public void testNegativeMaxAllocationIsRejected() {
        assertThrows(IllegalArgumentException.class, new Executable() {
            @Override
            public void execute() {
                new HttpContentDecompressor(-1);
            }
        });
        assertThrows(IllegalArgumentException.class, new Executable() {
            @Override
            public void execute() {
                new HttpContentDecompressor(true, -1);
            }
        });
    }

    // See CVE-2026-42587: a tiny 'snappy' body that expands to 512 KiB must be rejected once the
    // configured maxAllocation is exhausted, instead of being decompressed in full.
    @Test
    public void testSnappyDecompressionBombIsBounded() {
        assertDecompressionBoundedByMaxAllocation(HttpHeaderValues.SNAPPY.toString(), snappyBomb());
    }

    // Control for the test above: with the default (unlimited) maxAllocation the very same body is
    // fully decompressed, which proves the bomb really does reach the vulnerable code path.
    @Test
    public void testSnappyDecompressionIsUnlimitedByDefault() {
        assertBombFullyDecompressed(HttpHeaderValues.SNAPPY.toString(), snappyBomb());
    }

    // See CVE-2026-42587.
    @DisabledIf(value = "isNotSupported", disabledReason = "Brotli is not supported on this platform")
    @Test
    public void testBrotliDecompressionBombIsBounded() throws Throwable {
        Brotli.ensureAvailability();
        assertDecompressionBoundedByMaxAllocation(HttpHeaderValues.BR.toString(), brotliBomb());
    }

    // Control for the test above, see testSnappyDecompressionIsUnlimitedByDefault().
    @DisabledIf(value = "isNotSupported", disabledReason = "Brotli is not supported on this platform")
    @Test
    public void testBrotliDecompressionIsUnlimitedByDefault() throws Throwable {
        Brotli.ensureAvailability();
        assertBombFullyDecompressed(HttpHeaderValues.BR.toString(), brotliBomb());
    }

    // See CVE-2026-42587: the limit configured for 'br' / 'snappy' is only meaningful if the encodings
    // that are decoded by the zlib decoders honor it as well, otherwise it could just be side-stepped
    // by sending the very same bomb with Content-Encoding: gzip.
    @Test
    public void testGzipDecompressionBombIsBounded() {
        assertDecompressionBoundedByMaxAllocation(HttpHeaderValues.GZIP.toString(), zlibBomb(ZlibWrapper.GZIP));
    }

    // Control for the test above, see testSnappyDecompressionIsUnlimitedByDefault().
    @Test
    public void testGzipDecompressionIsUnlimitedByDefault() {
        assertBombFullyDecompressed(HttpHeaderValues.GZIP.toString(), zlibBomb(ZlibWrapper.GZIP));
    }

    // See CVE-2026-42587, see testGzipDecompressionBombIsBounded().
    @Test
    public void testDeflateDecompressionBombIsBounded() {
        assertDecompressionBoundedByMaxAllocation(HttpHeaderValues.DEFLATE.toString(), zlibBomb(ZlibWrapper.ZLIB));
    }

    // Control for the test above, see testSnappyDecompressionIsUnlimitedByDefault().
    @Test
    public void testDeflateDecompressionIsUnlimitedByDefault() {
        assertBombFullyDecompressed(HttpHeaderValues.DEFLATE.toString(), zlibBomb(ZlibWrapper.ZLIB));
    }

    private static void assertDecompressionBoundedByMaxAllocation(String contentEncoding, byte[] compressedBody) {
        EmbeddedChannel channel = new EmbeddedChannel(new HttpContentDecompressor(MAX_ALLOCATION));

        assertTrue(channel.writeInbound(newCompressedResponse(contentEncoding)));
        assertTrue(channel.readInbound() instanceof HttpResponse);

        Throwable error = null;
        try {
            channel.writeInbound(new DefaultLastHttpContent(Unpooled.wrappedBuffer(compressedBody)));
        } catch (Throwable cause) {
            error = cause;
        }
        long decompressed = drainDecompressedBytes(channel);
        finishQuietly(channel);

        assertNotNull(error, "the decompression bomb was not rejected for Content-Encoding: " + contentEncoding);
        assertTrue(error instanceof DecompressionException,
                "unexpected failure for Content-Encoding: " + contentEncoding + ": " + error);
        assertTrue(error.getMessage() != null && error.getMessage().contains("maximum size"),
                "unexpected failure message for Content-Encoding: " + contentEncoding + ": " + error.getMessage());
        assertTrue(decompressed <= MAX_ALLOCATION,
                "decompressed " + decompressed + " bytes for Content-Encoding: " + contentEncoding +
                        ", which exceeds the configured limit of " + MAX_ALLOCATION + " bytes");
    }

    private static void assertBombFullyDecompressed(String contentEncoding, byte[] compressedBody) {
        EmbeddedChannel channel = new EmbeddedChannel(new HttpContentDecompressor());

        assertTrue(channel.writeInbound(newCompressedResponse(contentEncoding)));
        assertTrue(channel.readInbound() instanceof HttpResponse);
        assertTrue(channel.writeInbound(new DefaultLastHttpContent(Unpooled.wrappedBuffer(compressedBody))));

        long decompressed = drainDecompressedBytes(channel);
        assertFalse(channel.finishAndReleaseAll());
        assertEquals(BOMB_SIZE, decompressed);
    }

    private static HttpResponse newCompressedResponse(String contentEncoding) {
        HttpResponse response = new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK);
        response.headers().set(HttpHeaderNames.CONTENT_ENCODING, contentEncoding);
        response.headers().set(HttpHeaderNames.TRANSFER_ENCODING, HttpHeaderValues.CHUNKED);
        return response;
    }

    private static long drainDecompressedBytes(EmbeddedChannel channel) {
        long total = 0;
        for (;;) {
            Object msg = channel.readInbound();
            if (msg == null) {
                break;
            }
            if (msg instanceof HttpContent) {
                total += ((HttpContent) msg).content().readableBytes();
            }
            ReferenceCountUtil.release(msg);
        }
        return total;
    }

    private static void finishQuietly(EmbeddedChannel channel) {
        try {
            channel.finishAndReleaseAll();
        } catch (Throwable ignore) {
            // The rejected decompression may still be pending on the channel; the caller asserts on
            // the failure it already captured.
        }
    }

    private static byte[] snappyBomb() {
        return compress(new SnappyFrameEncoder(), new byte[BOMB_SIZE]);
    }

    private static byte[] brotliBomb() {
        return compress(new BrotliEncoder(), new byte[BOMB_SIZE]);
    }

    private static byte[] zlibBomb(ZlibWrapper wrapper) {
        return compress(ZlibCodecFactory.newZlibEncoder(wrapper), new byte[BOMB_SIZE]);
    }

    private static byte[] compress(ChannelHandler encoder, byte[] plaintext) {
        EmbeddedChannel channel = new EmbeddedChannel(encoder);
        ByteBuf compressed = Unpooled.buffer();
        try {
            channel.writeOutbound(Unpooled.wrappedBuffer(plaintext));
            channel.finish();
            for (;;) {
                ByteBuf buf = channel.readOutbound();
                if (buf == null) {
                    break;
                }
                compressed.writeBytes(buf);
                buf.release();
            }
            byte[] result = new byte[compressed.readableBytes()];
            compressed.readBytes(result);
            return result;
        } finally {
            compressed.release();
            channel.finishAndReleaseAll();
        }
    }
}
