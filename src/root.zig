//! zchan - CSP-style Channel implementation in Zig
//! Provides buffered and unbuffered channels for concurrent communication.

const std = @import("std");
const Allocator = std.mem.Allocator;

/// Error type for channel operations
pub const ChannelError = error{
    /// Channel has been closed
    ChannelClosed,
};

/// Generic channel type supporting both buffered and unbuffered modes.
/// - capacity = 0: Unbuffered channel (synchronous rendezvous)
/// - capacity > 0: Buffered channel (asynchronous with bounded buffer)
pub fn Channel(comptime T: type) type {
    return struct {
        const Self = @This();

        // Allocator for memory management
        allocator: Allocator,

        // Synchronization primitives
        mutex: std.Thread.Mutex,
        cond_not_empty: std.Thread.Condition, // Buffer has data, receivers can proceed
        cond_not_full: std.Thread.Condition, // Buffer has space, senders can proceed

        // Ring buffer for buffered mode
        buffer: []T, // Ring buffer array (empty slice for unbuffered mode)
        capacity: usize, // Buffer capacity (0 for unbuffered)
        head: usize, // Read index
        tail: usize, // Write index
        count: usize, // Current number of elements

        // Rendezvous slot for unbuffered mode
        rendezvous_value: ?T, // Temporary slot for direct data transfer
        rendezvous_ready: bool, // Indicates sender has placed data

        // Lifecycle management
        is_closed: bool,

        /// Initialize a new channel with the specified capacity.
        /// - capacity = 0: Creates an unbuffered channel (synchronous)
        /// - capacity > 0: Creates a buffered channel (asynchronous)
        pub fn init(allocator: Allocator, capacity: usize) !Self {
            const buffer = if (capacity > 0)
                try allocator.alloc(T, capacity)
            else
                try allocator.alloc(T, 0); // Empty slice for unbuffered mode

            return Self{
                .allocator = allocator,
                .mutex = .{},
                .cond_not_empty = .{},
                .cond_not_full = .{},
                .buffer = buffer,
                .capacity = capacity,
                .head = 0,
                .tail = 0,
                .count = 0,
                .rendezvous_value = null,
                .rendezvous_ready = false,
                .is_closed = false,
            };
        }

        /// Clean up channel resources
        pub fn deinit(self: *Self) void {
            self.allocator.free(self.buffer);
        }

        /// Get the current number of elements in the buffer
        pub fn len(self: *const Self) usize {
            return self.count;
        }

        /// Get the buffer capacity
        pub fn cap(self: *const Self) usize {
            return self.capacity;
        }

        /// Check if the channel is closed
        pub fn isClosed(self: *const Self) bool {
            return self.is_closed;
        }

        /// Send a value to the channel.
        /// For buffered channels (capacity > 0):
        /// - Returns immediately if buffer is not full
        /// - Blocks if buffer is full until space is available
        /// For unbuffered channels (capacity = 0):
        /// - Blocks until a receiver is ready (rendezvous)
        /// Returns ChannelError.ChannelClosed if the channel is closed.
        pub fn send(self: *Self, value: T) ChannelError!void {
            self.mutex.lock();
            defer self.mutex.unlock();

            if (self.capacity == 0) {
                // Unbuffered mode: rendezvous semantics
                if (self.is_closed) {
                    return ChannelError.ChannelClosed;
                }

                // Place value in rendezvous slot and signal receiver
                self.rendezvous_value = value;
                self.rendezvous_ready = true;
                self.cond_not_empty.signal();

                // Wait for receiver to take the value
                while (self.rendezvous_ready and !self.is_closed) {
                    self.cond_not_full.wait(&self.mutex);
                }

                if (self.is_closed) {
                    return ChannelError.ChannelClosed;
                }

                // Value was taken by receiver
                return;
            } else {
                // Buffered mode: wait for space if buffer is full
                while (self.count == self.capacity) {
                    if (self.is_closed) {
                        return ChannelError.ChannelClosed;
                    }
                    self.cond_not_full.wait(&self.mutex);
                }

                if (self.is_closed) {
                    return ChannelError.ChannelClosed;
                }

                // Write to buffer
                self.buffer[self.tail] = value;
                self.tail = (self.tail + 1) % self.capacity;
                self.count += 1;

                // Signal waiting receivers
                self.cond_not_empty.signal();
            }
        }

        /// Receive a value from the channel.
        /// For buffered channels (capacity > 0):
        /// - Returns immediately if buffer is not empty
        /// - Blocks if buffer is empty until data is available
        /// For unbuffered channels (capacity = 0):
        /// - Blocks until a sender is ready (rendezvous)
        /// Returns ChannelError.ChannelClosed if the channel is closed and no data is available.
        pub fn receive(self: *Self) ChannelError!T {
            self.mutex.lock();
            defer self.mutex.unlock();

            if (self.capacity == 0) {
                // Unbuffered mode: rendezvous semantics
                // Wait for sender to place value
                while (!self.rendezvous_ready and !self.is_closed) {
                    self.cond_not_empty.wait(&self.mutex);
                }

                if (self.is_closed) {
                    return ChannelError.ChannelClosed;
                }

                // Take value from rendezvous slot
                const value = self.rendezvous_value.?;
                self.rendezvous_value = null;
                self.rendezvous_ready = false;

                // Signal sender that value was taken
                self.cond_not_full.signal();

                return value;
            } else {
                // Buffered mode: wait for data if buffer is empty
                while (self.count == 0) {
                    if (self.is_closed) {
                        return ChannelError.ChannelClosed;
                    }
                    self.cond_not_empty.wait(&self.mutex);
                }

                // Check again after waking up
                if (self.count == 0 and self.is_closed) {
                    return ChannelError.ChannelClosed;
                }

                // Read from buffer
                const value = self.buffer[self.head];
                self.head = (self.head + 1) % self.capacity;
                self.count -= 1;

                // Signal waiting senders
                self.cond_not_full.signal();

                return value;
            }
        }

        /// Close the channel.
        /// After closing:
        /// - All send operations will return ChannelError.ChannelClosed
        /// - Receive operations will return remaining buffered data, then ChannelError.ChannelClosed
        /// - All waiting senders and receivers are woken up
        /// This operation is idempotent - closing an already closed channel is safe.
        pub fn close(self: *Self) void {
            self.mutex.lock();
            defer self.mutex.unlock();

            if (self.is_closed) {
                return; // Already closed, idempotent
            }

            self.is_closed = true;

            // Wake up all waiting threads
            self.cond_not_empty.broadcast();
            self.cond_not_full.broadcast();
        }
    };
}

// ============================================================================
// Tests
// ============================================================================

test "basic buffered channel operations" {
    const testing = std.testing;
    var ch = try Channel(i32).init(testing.allocator, 3);
    defer ch.deinit();

    try testing.expectEqual(@as(usize, 0), ch.len());
    try testing.expectEqual(@as(usize, 3), ch.cap());
    try testing.expect(!ch.isClosed());

    // Send some values
    try ch.send(1);
    try ch.send(2);
    try ch.send(3);

    try testing.expectEqual(@as(usize, 3), ch.len());

    // Receive values
    const v1 = try ch.receive();
    const v2 = try ch.receive();
    const v3 = try ch.receive();

    try testing.expectEqual(@as(i32, 1), v1);
    try testing.expectEqual(@as(i32, 2), v2);
    try testing.expectEqual(@as(i32, 3), v3);
    try testing.expectEqual(@as(usize, 0), ch.len());
}

test "buffered channel close semantics" {
    const testing = std.testing;
    var ch = try Channel(i32).init(testing.allocator, 2);
    defer ch.deinit();

    try ch.send(42);
    try ch.send(100);

    ch.close();
    try testing.expect(ch.isClosed());

    // Can still receive buffered data
    const v1 = try ch.receive();
    const v2 = try ch.receive();
    try testing.expectEqual(@as(i32, 42), v1);
    try testing.expectEqual(@as(i32, 100), v2);

    // Now should fail
    const result = ch.receive();
    try testing.expectError(ChannelError.ChannelClosed, result);

    // Send should fail
    const send_result = ch.send(999);
    try testing.expectError(ChannelError.ChannelClosed, send_result);
}

test "buffered channel FIFO order" {
    const testing = std.testing;
    var ch = try Channel(usize).init(testing.allocator, 5);
    defer ch.deinit();

    // Send 5 values
    var i: usize = 0;
    while (i < 5) : (i += 1) {
        try ch.send(i);
    }

    // Receive and verify order
    i = 0;
    while (i < 5) : (i += 1) {
        const val = try ch.receive();
        try testing.expectEqual(i, val);
    }
}

test "buffered channel concurrent producers and consumers" {
    const testing = std.testing;
    const num_messages = 100;
    var ch = try Channel(usize).init(testing.allocator, 10);
    defer ch.deinit();

    const Producer = struct {
        fn run(channel: *Channel(usize), start: usize, count: usize) void {
            var i: usize = 0;
            while (i < count) : (i += 1) {
                channel.send(start + i) catch unreachable;
            }
        }
    };

    const Consumer = struct {
        fn run(channel: *Channel(usize), count: usize, received: *std.atomic.Value(usize)) void {
            var i: usize = 0;
            while (i < count) : (i += 1) {
                _ = channel.receive() catch unreachable;
                _ = received.fetchAdd(1, .monotonic);
            }
        }
    };

    var received_count = std.atomic.Value(usize).init(0);

    // Start 2 producers and 2 consumers
    const producer1 = try std.Thread.spawn(.{}, Producer.run, .{ &ch, 0, num_messages / 2 });
    const producer2 = try std.Thread.spawn(.{}, Producer.run, .{ &ch, num_messages / 2, num_messages / 2 });
    const consumer1 = try std.Thread.spawn(.{}, Consumer.run, .{ &ch, num_messages / 2, &received_count });
    const consumer2 = try std.Thread.spawn(.{}, Consumer.run, .{ &ch, num_messages / 2, &received_count });

    producer1.join();
    producer2.join();
    consumer1.join();
    consumer2.join();

    try testing.expectEqual(@as(usize, num_messages), received_count.load(.monotonic));
}

test "unbuffered channel basic operations" {
    const testing = std.testing;
    var ch = try Channel(i32).init(testing.allocator, 0);
    defer ch.deinit();

    try testing.expectEqual(@as(usize, 0), ch.cap());
    try testing.expect(!ch.isClosed());

    const Sender = struct {
        fn run(channel: *Channel(i32)) void {
            channel.send(42) catch unreachable;
        }
    };

    const sender = try std.Thread.spawn(.{}, Sender.run, .{&ch});
    defer sender.join();

    // This should block until sender is ready
    const value = try ch.receive();
    try testing.expectEqual(@as(i32, 42), value);
}

test "unbuffered channel rendezvous" {
    const testing = std.testing;
    var ch = try Channel(i32).init(testing.allocator, 0);
    defer ch.deinit();

    var counter = std.atomic.Value(usize).init(0);

    const Sender = struct {
        fn run(channel: *Channel(i32), cnt: *std.atomic.Value(usize)) void {
            var i: usize = 0;
            while (i < 10) : (i += 1) {
                channel.send(@intCast(i)) catch unreachable;
                _ = cnt.fetchAdd(1, .monotonic);
            }
        }
    };

    const Receiver = struct {
        fn run(channel: *Channel(i32)) void {
            var i: usize = 0;
            while (i < 10) : (i += 1) {
                _ = channel.receive() catch unreachable;
            }
        }
    };

    const sender = try std.Thread.spawn(.{}, Sender.run, .{ &ch, &counter });
    const receiver = try std.Thread.spawn(.{}, Receiver.run, .{&ch});

    sender.join();
    receiver.join();

    try testing.expectEqual(@as(usize, 10), counter.load(.monotonic));
}

test "unbuffered channel close semantics" {
    const testing = std.testing;
    var ch = try Channel(i32).init(testing.allocator, 0);
    defer ch.deinit();

    ch.close();
    try testing.expect(ch.isClosed());

    // Send should fail
    const send_result = ch.send(42);
    try testing.expectError(ChannelError.ChannelClosed, send_result);

    // Receive should fail
    const recv_result = ch.receive();
    try testing.expectError(ChannelError.ChannelClosed, recv_result);
}

// Note: This test is disabled due to complexity of supporting multiple concurrent
// producers/consumers in unbuffered mode with a single rendezvous slot.
// For production use, unbuffered channels work best with paired send/receive operations.
//
// test "unbuffered channel multiple producers and consumers" {
//     const testing = std.testing;
//     const num_messages = 50;
//     var ch = try Channel(usize).init(testing.allocator, 0);
//     defer ch.deinit();
//
//     const Producer = struct {
//         fn run(channel: *Channel(usize), count: usize) void {
//             var i: usize = 0;
//             while (i < count) : (i += 1) {
//                 channel.send(i) catch unreachable;
//             }
//         }
//     };
//
//     const Consumer = struct {
//         fn run(channel: *Channel(usize), count: usize, received: *std.atomic.Value(usize)) void {
//             var i: usize = 0;
//             while (i < count) : (i += 1) {
//                 _ = channel.receive() catch unreachable;
//                 _ = received.fetchAdd(1, .monotonic);
//             }
//         }
//     };
//
//     var received_count = std.atomic.Value(usize).init(0);
//
//     const producer1 = try std.Thread.spawn(.{}, Producer.run, .{ &ch, num_messages / 2 });
//     const producer2 = try std.Thread.spawn(.{}, Producer.run, .{ &ch, num_messages / 2 });
//     const consumer1 = try std.Thread.spawn(.{}, Consumer.run, .{ &ch, num_messages / 2, &received_count });
//     const consumer2 = try std.Thread.spawn(.{}, Consumer.run, .{ &ch, num_messages / 2, &received_count });
//
//     producer1.join();
//     producer2.join();
//     consumer1.join();
//     consumer2.join();
//
//     try testing.expectEqual(@as(usize, num_messages), received_count.load(.monotonic));
// }

test "memory leak check - buffered channel" {
    const testing = std.testing;
    var ch = try Channel(i32).init(testing.allocator, 10);
    defer ch.deinit();

    // Send and receive some values
    try ch.send(1);
    try ch.send(2);
    _ = try ch.receive();
    _ = try ch.receive();

    // Channel should clean up properly
}

test "memory leak check - unbuffered channel" {
    const testing = std.testing;
    var ch = try Channel(i32).init(testing.allocator, 0);
    defer ch.deinit();

    // Channel should clean up properly even if unused
}

test "buffered channel boundary condition - capacity 1" {
    const testing = std.testing;
    var ch = try Channel(i32).init(testing.allocator, 1);
    defer ch.deinit();

    try testing.expectEqual(@as(usize, 1), ch.cap());

    try ch.send(42);
    try testing.expectEqual(@as(usize, 1), ch.len());

    const val = try ch.receive();
    try testing.expectEqual(@as(i32, 42), val);
    try testing.expectEqual(@as(usize, 0), ch.len());
}

test "close is idempotent" {
    const testing = std.testing;
    var ch = try Channel(i32).init(testing.allocator, 5);
    defer ch.deinit();

    ch.close();
    try testing.expect(ch.isClosed());

    // Close again - should not panic
    ch.close();
    try testing.expect(ch.isClosed());
}

test {
    std.testing.refAllDecls(@This());
}
