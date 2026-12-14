/*
 * Copyright © 2016-2026 The LmdbJava Open Source Project
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.lmdbjava;

import static java.nio.ByteBuffer.allocateDirect;
import static java.nio.ByteOrder.LITTLE_ENDIAN;
import static java.util.Objects.requireNonNull;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;

/**
 * Converts between a primitive <code>long</code> and a buffer holding it in native byte order.
 *
 * <p>This is <strong>only</strong> correct for a {@link DbiFlags#MDB_INTEGERKEY} database, because
 * native byte order is the encoding such a database requires and nothing else uses it. A database
 * without that flag orders keys as unsigned bytes, so on a little endian machine a buffer produced
 * here would sort by its least significant byte first. Do not reach for this class to build keys
 * generally.
 *
 * <p>{@link Dbi} and {@link Cursor} already take integer keys as primitives, so this exists for the
 * places that still need a buffer, notably the {@link KeyRange} bounds passed to {@link
 * Dbi#iterate(Txn, KeyRange)}.
 *
 * <p>Obtain an instance for the buffer type in use with {@link #forBufferType(Class)}:
 *
 * <pre>{@code
 * BufferUtils<ByteBuffer> utils = BufferUtils.forBufferType(ByteBuffer.class);
 * KeyRange<ByteBuffer> range = KeyRange.closed(utils.fromLong(100L), utils.fromLong(200L));
 * }</pre>
 *
 * @param <T> buffer type
 */
public abstract class BufferUtils<T> {

  /** Package private, as only the nested implementations are intended to extend this. */
  BufferUtils() {}

  /**
   * Obtain the utility for a buffer type.
   *
   * <p>The type must be exactly one of the types LmdbJava ships a {@link BufferProxy} for: {@link
   * ByteBuffer}, <code>byte[]</code>, <code>org.agrona.DirectBuffer</code> or <code>
   * io.netty.buffer.ByteBuf</code>. The Agrona and Netty classes are loaded only if asked for, so
   * this method is safe to call when those optional dependencies are absent.
   *
   * @param <T> buffer type
   * @param bufferType the buffer type to obtain a utility for (not null)
   * @return a non-null utility for that buffer type
   * @throws IllegalArgumentException if the type is not one of the supported buffer types
   */
  @SuppressWarnings("unchecked")
  public static <T> BufferUtils<T> forBufferType(final Class<T> bufferType) {
    requireNonNull(bufferType);
    // Dispatch on the name so the optional Agrona and Netty classes are not loaded unless chosen
    switch (bufferType.getName()) {
      case "java.nio.ByteBuffer":
        return (BufferUtils<T>) new ByteBufferUtils();
      case "[B":
        return (BufferUtils<T>) new ByteArrayUtils();
      case "org.agrona.DirectBuffer":
        return (BufferUtils<T>) new DirectBufferUtils();
      case "io.netty.buffer.ByteBuf":
        return (BufferUtils<T>) new ByteBufUtils();
      default:
        throw new IllegalArgumentException(
            "No BufferUtils for buffer type " + bufferType.getName());
    }
  }

  /**
   * Create a buffer holding {@code value} in native byte order, as a {@link
   * DbiFlags#MDB_INTEGERKEY} database stores its keys.
   *
   * @param value the value to encode
   * @return a new buffer of {@link Long#BYTES} bytes holding the value in native byte order
   */
  public abstract T fromLong(long value);

  /**
   * Read a buffer holding a native byte order value, as written by {@link #fromLong(long)}.
   *
   * @param buffer the buffer to decode (not null)
   * @return the value the buffer holds
   * @throws IllegalArgumentException if the buffer does not hold exactly {@link Long#BYTES} bytes
   */
  public abstract long toLong(T buffer);

  static void requireLongSized(final int bytes) {
    if (bytes != Long.BYTES) {
      throw new IllegalArgumentException("Buffer holds " + bytes + " bytes, so it is not a long");
    }
  }

  /** Utility for {@link ByteBuffer} buffers, as used by {@link ByteBufferProxy}. */
  private static final class ByteBufferUtils extends BufferUtils<ByteBuffer> {

    @Override
    public ByteBuffer fromLong(final long value) {
      final ByteBuffer buffer = allocateDirect(Long.BYTES).order(ByteOrder.nativeOrder());
      buffer.putLong(0, value);
      return buffer;
    }

    @Override
    public long toLong(final ByteBuffer buffer) {
      requireNonNull(buffer);
      requireLongSized(buffer.remaining());
      return buffer.duplicate().order(ByteOrder.nativeOrder()).getLong(buffer.position());
    }
  }

  /** Utility for <code>byte[]</code> buffers, as used by {@link ByteArrayProxy}. */
  private static final class ByteArrayUtils extends BufferUtils<byte[]> {

    @Override
    public byte[] fromLong(final long value) {
      final boolean littleEndian = ByteOrder.nativeOrder() == LITTLE_ENDIAN;
      final byte[] bytes = new byte[Long.BYTES];
      for (int i = 0; i < Long.BYTES; i++) {
        final int index = littleEndian ? i : Long.BYTES - 1 - i;
        bytes[index] = (byte) (value >>> (i * Byte.SIZE));
      }
      return bytes;
    }

    @Override
    public long toLong(final byte[] buffer) {
      requireNonNull(buffer);
      requireLongSized(buffer.length);
      final boolean littleEndian = ByteOrder.nativeOrder() == LITTLE_ENDIAN;
      long value = 0;
      for (int i = 0; i < Long.BYTES; i++) {
        final int index = littleEndian ? i : Long.BYTES - 1 - i;
        value |= (buffer[index] & 0xFFL) << (i * Byte.SIZE);
      }
      return value;
    }
  }

  /** Utility for Agrona buffers, as used by {@link DirectBufferProxy}. */
  private static final class DirectBufferUtils extends BufferUtils<org.agrona.DirectBuffer> {

    @Override
    public org.agrona.DirectBuffer fromLong(final long value) {
      final org.agrona.MutableDirectBuffer buffer =
          new org.agrona.concurrent.UnsafeBuffer(allocateDirect(Long.BYTES));
      buffer.putLong(0, value, ByteOrder.nativeOrder());
      return buffer;
    }

    @Override
    public long toLong(final org.agrona.DirectBuffer buffer) {
      requireNonNull(buffer);
      requireLongSized(buffer.capacity());
      return buffer.getLong(0, ByteOrder.nativeOrder());
    }
  }

  /** Utility for Netty buffers, as used by {@link ByteBufProxy}. */
  private static final class ByteBufUtils extends BufferUtils<io.netty.buffer.ByteBuf> {

    @Override
    public io.netty.buffer.ByteBuf fromLong(final long value) {
      final io.netty.buffer.ByteBuf buffer =
          io.netty.buffer.PooledByteBufAllocator.DEFAULT.directBuffer(Long.BYTES, Long.BYTES);
      if (ByteOrder.nativeOrder() == LITTLE_ENDIAN) {
        buffer.writeLongLE(value);
      } else {
        buffer.writeLong(value);
      }
      return buffer;
    }

    @Override
    public long toLong(final io.netty.buffer.ByteBuf buffer) {
      requireNonNull(buffer);
      requireLongSized(buffer.readableBytes());
      final int index = buffer.readerIndex();
      return ByteOrder.nativeOrder() == LITTLE_ENDIAN
          ? buffer.getLongLE(index)
          : buffer.getLong(index);
    }
  }
}
