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

import io.netty.buffer.AbstractByteBufAllocator;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.buffer.Unpooled;
import io.netty.buffer.UnpooledDirectByteBuf;
import io.netty.buffer.UnpooledHeapByteBuf;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.compression.Brotli;
import io.netty.handler.codec.compression.BrotliEncoder;
import io.netty.handler.codec.compression.CompressionOptions;
import io.netty.handler.codec.compression.DecompressionException;
import io.netty.handler.codec.compression.SnappyFrameEncoder;
import io.netty.handler.codec.compression.ZlibCodecFactory;
import io.netty.handler.codec.compression.ZlibWrapper;
import io.netty.util.ReferenceCountUtil;
import io.netty.util.internal.PlatformDependent;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIf;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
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

    /**
     * Size of the plaintext (all zeros) hidden inside the bodies of the streaming tests. Holding its whole
     * expansion at once would exceed {@link #STREAMED_MEMORY_BOUND} many times over.
     */
    private static final int STREAMED_BODY_SIZE = 16 * 1024 * 1024;

    /**
     * Upper bound for the bytes that may be in use at once while a body is decompressed and streamed.
     */
    private static final long STREAMED_MEMORY_BOUND = 1024 * 1024;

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

    static String[] encodings() {
        List<String> encodings = new ArrayList<String>();
        encodings.add("gzip");
        encodings.add("deflate");
        if (Brotli.isAvailable()) {
            encodings.add("br");
        }
        encodings.add("snappy");
        return encodings.toArray(new String[0]);
    }

    // See CVE-2025-58057.
    @ParameterizedTest
    @MethodSource("encodings")
    public void testZipBomb(String encoding) {
        int chunkSize = 1024 * 1024;
        int numberOfChunks = 64;
        // Less than the decompressed size, so the decompressed content must not be held until the whole input
        // is decompressed.
        int memoryLimit = chunkSize * 32;

        // HttpContentCompressor() only supports gzip and deflate, enable all the supported encodings.
        EmbeddedChannel compressionChannel = new EmbeddedChannel(
                new HttpContentCompressor((CompressionOptions[]) null));
        DefaultFullHttpRequest req = new DefaultFullHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/");
        req.headers().set(HttpHeaderNames.ACCEPT_ENCODING, encoding);
        compressionChannel.writeInbound(req);

        DefaultHttpResponse response = new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK);
        response.headers().set(HttpHeaderNames.TRANSFER_ENCODING, HttpHeaderValues.CHUNKED);
        compressionChannel.writeOutbound(response);

        for (int i = 0; i < numberOfChunks; i++) {
            ByteBuf buffer = compressionChannel.alloc().buffer(chunkSize);
            buffer.writeZero(chunkSize);
            compressionChannel.writeOutbound(new DefaultHttpContent(buffer));
        }
        compressionChannel.writeOutbound(LastHttpContent.EMPTY_LAST_CONTENT);
        compressionChannel.finish();
        compressionChannel.releaseInbound();

        ByteBuf compressed = compressionChannel.alloc().buffer();
        HttpMessage message = null;
        while (true) {
            HttpObject obj = compressionChannel.readOutbound();
            if (obj == null) {
                break;
            }
            if (obj instanceof HttpMessage) {
                message = (HttpMessage) obj;
            }
            if (obj instanceof HttpContent) {
                HttpContent content = (HttpContent) obj;
                compressed.writeBytes(content.content());
                content.release();
            }
        }
        assertEquals(encoding, message.headers().get(HttpHeaderNames.CONTENT_ENCODING));

        PooledByteBufAllocator allocator = new PooledByteBufAllocator(false);

        ZipBombIncomingHandler incomingHandler = new ZipBombIncomingHandler(memoryLimit);
        EmbeddedChannel decompressChannel = new EmbeddedChannel(new HttpContentDecompressor(false), incomingHandler);
        decompressChannel.config().setAllocator(allocator);
        decompressChannel.writeInbound(message);
        decompressChannel.writeInbound(new DefaultLastHttpContent(compressed));

        assertEquals((long) chunkSize * numberOfChunks, incomingHandler.total);
    }

    // See CVE-2025-58057: without a maxAllocation the content is not limited, but it must still be forwarded in
    // bounded buffers as soon as it is decompressed, instead of being held until the whole input chunk is done.
    @ParameterizedTest
    @MethodSource("encodings")
    public void testUnlimitedDecompressionIsStreamed(String encoding) {
        byte[] body = compressZeros(encoding, STREAMED_BODY_SIZE);
        assertDecompressionIsStreamed(new HttpContentDecompressor(), encoding, body);
        assertDecompressionIsStreamed(new HttpContentDecompressor(true), encoding, body);
        // A limit that is not exceeded must not make the decoders buffer the content either.
        assertDecompressionIsStreamed(new HttpContentDecompressor(STREAMED_BODY_SIZE), encoding, body);
    }

    // See CVE-2025-58057: the JZlib based decoder, used if -Dio.netty.noJdkZlibDecoder=true, is streamed as well.
    @Test
    public void testUnlimitedJZlibDecompressionIsStreamed() {
        assertDecompressionIsStreamed(new JZlibContentDecompressor(), "gzip",
                compressZeros("gzip", STREAMED_BODY_SIZE));
        assertDecompressionIsStreamed(new JZlibContentDecompressor(), "deflate",
                compressZeros("deflate", STREAMED_BODY_SIZE));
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

    /**
     * Decompresses {@code compressedBody}, delivered as a single {@link LastHttpContent}, and asserts that its
     * expansion was forwarded in bounded buffers as it was produced, so only a fraction of it was ever in use at once.
     */
    private static void assertDecompressionIsStreamed(HttpContentDecoder decompressor, String contentEncoding,
                                                      byte[] compressedBody) {
        CountingAllocator allocator = new CountingAllocator();
        StreamedContentHandler handler = new StreamedContentHandler();
        EmbeddedChannel channel = new EmbeddedChannel(decompressor, handler);
        channel.config().setAllocator(allocator);

        channel.writeInbound(newCompressedResponse(contentEncoding));
        channel.writeInbound(new DefaultLastHttpContent(Unpooled.wrappedBuffer(compressedBody)));
        assertFalse(channel.finishAndReleaseAll());

        assertNull(handler.contentEncoding, "Content-Encoding: " + contentEncoding + " was not decompressed");
        assertTrue(handler.lastContentReceived, "LastHttpContent for Content-Encoding: " + contentEncoding);
        assertEquals(STREAMED_BODY_SIZE, handler.total, "decompressed bytes for Content-Encoding: " + contentEncoding);
        assertTrue(handler.maxContentSize <= HttpDecompressionOutput.MAX_BUFFER_SIZE,
                "decompressed buffer of " + handler.maxContentSize + " bytes for Content-Encoding: " +
                        contentEncoding);
        // Each buffer is released by the next handler before the next one is decompressed, so only a fraction of
        // the decompressed content is ever in use at once.
        assertTrue(allocator.peakUsedBytes() < STREAMED_MEMORY_BOUND,
                allocator.peakUsedBytes() + " bytes in use at once for Content-Encoding: " + contentEncoding);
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

    private static byte[] compressZeros(String contentEncoding, int size) {
        byte[] plaintext = new byte[size];
        if ("gzip".equals(contentEncoding)) {
            return compress(ZlibCodecFactory.newZlibEncoder(ZlibWrapper.GZIP), plaintext);
        }
        if ("deflate".equals(contentEncoding)) {
            return compress(ZlibCodecFactory.newZlibEncoder(ZlibWrapper.ZLIB), plaintext);
        }
        if ("br".equals(contentEncoding)) {
            // BrotliEncoder uses quality 4 by default, higher qualities are very slow for bodies of several MiB.
            return compress(new BrotliEncoder(), plaintext);
        }
        if ("snappy".equals(contentEncoding)) {
            return compress(new SnappyFrameEncoder(), plaintext);
        }
        throw new IllegalArgumentException(contentEncoding);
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

    private static final class ZipBombIncomingHandler extends ChannelInboundHandlerAdapter {
        final int memoryLimit;
        long total;

        ZipBombIncomingHandler(int memoryLimit) {
            this.memoryLimit = memoryLimit;
        }

        @Override
        public void channelRead(ChannelHandlerContext ctx, Object msg) {
            PooledByteBufAllocator allocator = (PooledByteBufAllocator) ctx.alloc();
            assertTrue(allocator.metric().usedHeapMemory() < memoryLimit);
            assertTrue(allocator.metric().usedDirectMemory() < memoryLimit);

            if (msg instanceof HttpContent) {
                HttpContent buf = (HttpContent) msg;
                total += buf.content().readableBytes();
                buf.release();
            }
        }
    }

    /**
     * Consumes the decompressed content right away, like an application that streams it somewhere else.
     */
    private static final class StreamedContentHandler extends ChannelInboundHandlerAdapter {
        String contentEncoding;
        long total;
        int maxContentSize;
        boolean lastContentReceived;

        @Override
        public void channelRead(ChannelHandlerContext ctx, Object msg) {
            if (msg instanceof HttpMessage) {
                contentEncoding = ((HttpMessage) msg).headers().get(HttpHeaderNames.CONTENT_ENCODING);
            }
            if (msg instanceof HttpContent) {
                int size = ((HttpContent) msg).content().readableBytes();
                total += size;
                maxContentSize = Math.max(maxContentSize, size);
                if (msg instanceof LastHttpContent) {
                    lastContentReceived = true;
                }
            }
            ReferenceCountUtil.release(msg);
        }
    }

    /**
     * {@link HttpContentDecompressor} as used if {@code -Dio.netty.noJdkZlibDecoder=true}: {@code gzip} and
     * {@code deflate} are decoded with JZlib.
     */
    private static final class JZlibContentDecompressor extends HttpContentDecompressor {
        @Override
        protected EmbeddedChannel newContentDecoder(String contentEncoding) throws Exception {
            final ZlibWrapper wrapper;
            if (HttpHeaderValues.GZIP.contentEqualsIgnoreCase(contentEncoding)) {
                wrapper = ZlibWrapper.GZIP;
            } else if (HttpHeaderValues.DEFLATE.contentEqualsIgnoreCase(contentEncoding)) {
                wrapper = ZlibWrapper.ZLIB_OR_NONE;
            } else {
                return super.newContentDecoder(contentEncoding);
            }
            return new EmbeddedChannel(ctx.channel().id(), ctx.channel().metadata().hasDisconnect(),
                    ctx.channel().config(), new HttpJZlibDecoder(wrapper), new HttpDecompressionAllocationGuard(0));
        }
    }

    /**
     * Tracks the bytes of the buffers it creates that are in use, including when a buffer grows.
     */
    private static final class CountingAllocator extends AbstractByteBufAllocator {
        private final AtomicLong usedBytes = new AtomicLong();
        private final AtomicLong peakUsedBytes = new AtomicLong();

        CountingAllocator() {
            super(false);
        }

        /**
         * Returns the maximum number of bytes of the buffers it created that were not released at the same time.
         */
        long peakUsedBytes() {
            return peakUsedBytes.get();
        }

        private void allocated(int bytes) {
            long used = usedBytes.addAndGet(bytes);
            for (;;) {
                long peak = peakUsedBytes.get();
                if (used <= peak || peakUsedBytes.compareAndSet(peak, used)) {
                    break;
                }
            }
        }

        private void freed(int bytes) {
            usedBytes.addAndGet(-bytes);
        }

        @Override
        protected ByteBuf newHeapBuffer(int initialCapacity, int maxCapacity) {
            return new UnpooledHeapByteBuf(this, initialCapacity, maxCapacity) {
                @Override
                protected byte[] allocateArray(int initialCapacity) {
                    allocated(initialCapacity);
                    return super.allocateArray(initialCapacity);
                }

                @Override
                protected void freeArray(byte[] array) {
                    freed(array.length);
                    super.freeArray(array);
                }
            };
        }

        @Override
        protected ByteBuf newDirectBuffer(int initialCapacity, int maxCapacity) {
            return new UnpooledDirectByteBuf(this, initialCapacity, maxCapacity) {
                @Override
                protected ByteBuffer allocateDirect(int initialCapacity) {
                    allocated(initialCapacity);
                    return super.allocateDirect(initialCapacity);
                }

                @Override
                protected void freeDirect(ByteBuffer buffer) {
                    freed(buffer.capacity());
                    super.freeDirect(buffer);
                }
            };
        }

        @Override
        public boolean isDirectBufferPooled() {
            return false;
        }
    }
}
