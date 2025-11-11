const std = @import("std");
const zchan = @import("zchan");

/// Example: Buffered channel usage
fn bufferedChannelExample(allocator: std.mem.Allocator) !void {
    std.debug.print("\n=== Buffered Channel Example ===\n", .{});

    // Create a buffered channel with capacity 3
    var ch = try zchan.Channel(i32).init(allocator, 3);
    defer ch.deinit();

    // Send values without blocking (buffer not full)
    try ch.send(1);
    try ch.send(2);
    try ch.send(3);

    std.debug.print("Sent 3 values. Channel length: {}, capacity: {}\n", .{ ch.len(), ch.cap() });

    // Receive values
    const v1 = try ch.receive();
    const v2 = try ch.receive();
    const v3 = try ch.receive();

    std.debug.print("Received: {}, {}, {}\n", .{ v1, v2, v3 });
}

/// Example: Unbuffered channel usage (rendezvous)
fn unbufferedChannelExample(allocator: std.mem.Allocator) !void {
    std.debug.print("\n=== Unbuffered Channel Example ===\n", .{});

    // Create an unbuffered channel (capacity = 0)
    var ch = try zchan.Channel([]const u8).init(allocator, 0);
    defer ch.deinit();

    const Sender = struct {
        fn run(channel: *zchan.Channel([]const u8)) void {
            std.debug.print("Sender: sending message...\n", .{});
            channel.send("Hello from sender!") catch unreachable;
            std.debug.print("Sender: message sent (rendezvous complete)\n", .{});
        }
    };

    const sender = try std.Thread.spawn(.{}, Sender.run, .{&ch});
    defer sender.join();

    // Receiver: wait for sender's rendezvous
    std.debug.print("Receiver: receiving message...\n", .{});
    const msg = try ch.receive();
    std.debug.print("Receiver: received '{s}'\n", .{msg});
}

/// Example: Producer-Consumer pattern with buffered channel
fn producerConsumerExample(allocator: std.mem.Allocator) !void {
    std.debug.print("\n=== Producer-Consumer Example ===\n", .{});

    var ch = try zchan.Channel(usize).init(allocator, 5);
    defer ch.deinit();

    const Producer = struct {
        fn run(channel: *zchan.Channel(usize)) void {
            var i: usize = 0;
            while (i < 10) : (i += 1) {
                channel.send(i) catch unreachable;
                std.debug.print("Produced: {}\n", .{i});
            }
            channel.close();
        }
    };

    const Consumer = struct {
        fn run(channel: *zchan.Channel(usize)) void {
            while (true) {
                const value = channel.receive() catch |err| {
                    if (err == zchan.ChannelError.ChannelClosed) {
                        std.debug.print("Consumer: channel closed, exiting\n", .{});
                        break;
                    }
                    unreachable;
                };
                std.debug.print("Consumed: {}\n", .{value});
            }
        }
    };

    const producer = try std.Thread.spawn(.{}, Producer.run, .{&ch});
    const consumer = try std.Thread.spawn(.{}, Consumer.run, .{&ch});

    producer.join();
    consumer.join();
}

/// Example: Channel close semantics
fn closeSemanticExample(allocator: std.mem.Allocator) !void {
    std.debug.print("\n=== Close Semantic Example ===\n", .{});

    var ch = try zchan.Channel(i32).init(allocator, 2);
    defer ch.deinit();

    // Send some values
    try ch.send(100);
    try ch.send(200);

    // Close the channel
    ch.close();
    std.debug.print("Channel closed\n", .{});

    // Can still receive buffered data
    const v1 = try ch.receive();
    const v2 = try ch.receive();
    std.debug.print("Received buffered data: {}, {}\n", .{ v1, v2 });

    // Now should fail
    const result = ch.receive();
    if (result) |_| {
        std.debug.print("Unexpected success\n", .{});
    } else |err| {
        std.debug.print("Receive after drain: {}\n", .{err});
    }

    // Send should also fail
    const send_result = ch.send(300);
    if (send_result) |_| {
        std.debug.print("Unexpected success\n", .{});
    } else |err| {
        std.debug.print("Send after close: {}\n", .{err});
    }
}

pub fn main() !void {
    var gpa = std.heap.GeneralPurposeAllocator(.{}){};
    defer _ = gpa.deinit();
    const allocator = gpa.allocator();

    std.debug.print("zchan - CSP-style Channel Library Examples\n", .{});
    std.debug.print("==========================================\n", .{});

    try bufferedChannelExample(allocator);
    try unbufferedChannelExample(allocator);
    try producerConsumerExample(allocator);
    try closeSemanticExample(allocator);

    std.debug.print("\nAll examples completed successfully!\n", .{});
}
