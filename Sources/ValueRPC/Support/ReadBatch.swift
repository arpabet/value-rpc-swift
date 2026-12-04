//
// Copyright (c) 2026 Karagatan LLC.
// SPDX-License-Identifier: BUSL-1.1

#if canImport(Darwin)
import Darwin
#elseif canImport(Glibc)
import Glibc
#elseif canImport(Musl)
import Musl
#endif

/// What a reader delivers at once, from one read of the transport. The
/// consumers of streams that wait for values are woken at its end, not at
/// each value: one that keeps up with the network takes all the values of a
/// read after one wake-up of its task rather than one a value. (Go's reader
/// hands each value to a goroutine through a channel, which costs it little;
/// resuming a task costs a thread's wake-up.) Batches are per thread: a
/// value offered outside one is handed over at once.
enum ReadBatch {
    /// The streams to wake at the end of a batch; its thread's alone.
    final class Pending {
        fileprivate var buffers: [StreamBuffer] = []

        /// Wakes `buffer` at the end of the batch.
        func add(_ buffer: StreamBuffer) {
            buffers.append(buffer)
        }
    }

    private static let key: pthread_key_t = {
        var k = pthread_key_t()
        pthread_key_create(&k, nil)
        return k
    }()

    /// The batch running on this thread, if one is.
    static var current: Pending? {
        guard let p = pthread_getspecific(key) else {
            return nil
        }
        return Unmanaged<Pending>.fromOpaque(p).takeUnretainedValue()
    }

    /// Runs `deliver` as a batch, then wakes the streams it gave values to.
    /// One inside another is part of the outer one.
    static func run<T>(_ deliver: () throws -> T) rethrows -> T {
        if pthread_getspecific(key) != nil {
            return try deliver()
        }
        let pending = Pending()
        pthread_setspecific(key, Unmanaged.passUnretained(pending).toOpaque())
        defer {
            pthread_setspecific(key, nil)
            for b in pending.buffers {
                b.wake()
            }
        }
        return try deliver()
    }
}
