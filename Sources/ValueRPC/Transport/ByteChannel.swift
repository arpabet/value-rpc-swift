//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

import ArpabetValue
import Dispatch

/// A connection that carries bytes: a socket, a Network.framework
/// connection, a TLS stream, a pipe. Framing and WebSocket are built on it.
protocol ByteChannel: AnyObject, Sendable {
    var info: ConnectionInfo { get }

    /// Starts reading. `onRead` gets each chunk, in order, one call at a time
    /// (the bytes are valid during the call only); `onClose` is called once,
    /// at the end of the stream (nil) or on an error.
    func start(onRead: @escaping @Sendable (UnsafeRawBufferPointer) -> Void,
               onClose: @escaping @Sendable (Error?) -> Void)

    /// Stops reading until `resume`. Called from `onRead` only.
    func pause()

    /// Reads again after `pause`; from any thread.
    func resume()

    /// Writes all of `bytes`, then calls `completion` (nil on success). One
    /// write at a time.
    func write(_ bytes: [UInt8], completion: @escaping @Sendable (Error?) -> Void)

    /// Closes the channel; a write in progress completes with an error.
    func close()
}

/// Accepts byte channels: a socket listener, a TLS listener.
protocol ChannelListener: AnyObject, Sendable {
    /// `host:port` (the path of a Unix socket).
    var address: String { get }
    func acceptChannels(keepAlive: Double, accepted: @escaping @Sendable (any ByteChannel) -> Void,
                        failed: @escaping @Sendable (Error, Double) -> Void)
    func close()
}

/// A message connection over a byte channel with vRPC's stream framing:
/// `[4-byte big-endian length][MessagePack map]`.
final class FramedConnection: MessageConnection, @unchecked Sendable {
    let channel: any ByteChannel
    private var decoder: FrameDecoder
    private var buffer: [UInt8] = []
    private var paused = false

    init(_ channel: any ByteChannel, dialect: WireDialect, capacity: Int, writeTimeout: Double,
         maxFrameSize: Int, limits: Limits = .default) {
        self.channel = channel
        decoder = FrameDecoder(maxFrameSize: maxFrameSize, limits: limits)
        super.init(info: channel.info, dialect: dialect, capacity: capacity, writeTimeout: writeTimeout)
    }

    override func startReading() {
        channel.start(onRead: { [self] bytes in
            decoder.append(bytes)
            frames()
        }, onClose: { [self] error in
            close(error: error ?? EndOfStream())
        })
    }

    /// Delivers the whole frames received, as one batch; on the channel's
    /// read thread.
    private func frames() {
        ReadBatch.run {
            do {
                while let m = try decoder.nextEnvelope(dialect) {
                    deliver(m)
                    if pauseIfFull({ [self] in channel.resume() }) {
                        channel.pause()
                        // What is left is read when reading resumes: the next
                        // chunk, or nothing (an empty one) to read on with.
                        return
                    }
                }
            } catch {
                close(error: error)
            }
        }
    }

    override func write(_ batch: [OutboundEnvelope], completion: @escaping @Sendable (Error?) -> Void) {
        buffer.removeAll(keepingCapacity: buffer.capacity <= Framing.reusableWriteBufferCapacity)
        for e in batch {
            Framing.appendFrame(e, to: &buffer, dialect)
        }
        channel.write(buffer, completion: completion)
    }

    override func closeTransport() {
        channel.close()
    }
}

/// The peer closed the connection.
struct EndOfStream: Error, CustomStringConvertible {
    var description: String {
        "EOF"
    }
}
