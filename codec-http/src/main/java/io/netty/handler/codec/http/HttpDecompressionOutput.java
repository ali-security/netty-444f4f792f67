/*
 * Copyright 2026 The Netty Project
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
import io.netty.channel.ChannelHandlerContext;

/**
 * Bounded output of the content decoders used by {@link HttpContentDecompressor}.
 * <p>
 * The decoders write the decompressed bytes into the buffer returned by {@link #writableBuffer}. That
 * buffer never grows past {@link #MAX_BUFFER_SIZE} bytes: once it is full it is forwarded to the next
 * handler right away and a new one is allocated, so the whole expansion of an input chunk is never
 * held in memory at once.
 */
final class HttpDecompressionOutput {

    /**
     * Maximum size of a single decompressed buffer.
     */
    static final int MAX_BUFFER_SIZE = 64 * 1024;

    private static final int MIN_BUFFER_SIZE = 256;

    private boolean needsRead;
    private ByteBuf buffer;

    /**
     * Called by the decoders when they start to decode the next input.
     */
    void readStarted() {
        needsRead = true;
    }

    /**
     * Returns {@code true} if nothing was forwarded since {@link #readStarted()} was called.
     */
    boolean needsRead() {
        return needsRead;
    }

    /**
     * Returns the buffer to decompress into, with at least one writable byte. If the current buffer is
     * full and cannot grow any further, it is forwarded first.
     *
     * @param preferredSize the number of bytes the decoder expects to write
     */
    ByteBuf writableBuffer(ChannelHandlerContext ctx, long preferredSize) {
        ByteBuf buf = buffer;
        if (buf != null) {
            if (buf.isWritable()) {
                return buf;
            }
            if (buf.capacity() < buf.maxCapacity()) {
                buf.ensureWritable((int) Math.max(1, Math.min(preferredSize, buf.maxCapacity())), true);
                return buf;
            }
            buffer = null;
            forward(ctx, buf);
        }
        int initialCapacity = (int) Math.min(Math.max(preferredSize, MIN_BUFFER_SIZE), MAX_BUFFER_SIZE);
        buf = ctx.alloc().heapBuffer(initialCapacity, MAX_BUFFER_SIZE);
        buffer = buf;
        return buf;
    }

    /**
     * Forwards the bytes that were decompressed into the current buffer, if any.
     */
    void flush(ChannelHandlerContext ctx) {
        ByteBuf buf = buffer;
        if (buf != null) {
            buffer = null;
            if (buf.isReadable()) {
                forward(ctx, buf);
            } else {
                buf.release();
            }
        }
    }

    /**
     * Releases the current buffer without forwarding it.
     */
    void release() {
        ByteBuf buf = buffer;
        if (buf != null) {
            buffer = null;
            buf.release();
        }
    }

    /**
     * Forwards {@code buf} to the next handler.
     */
    void forward(ChannelHandlerContext ctx, ByteBuf buf) {
        needsRead = false;
        ctx.fireChannelRead(buf);
    }
}
