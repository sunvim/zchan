# zchan

CSP-style Channel implementation in Zig, providing both buffered and unbuffered channels for concurrent communication.

## Features

- **Type-safe generic channels**: Supports any Zig type
- **Unified API**: Single `Channel(T)` type for both buffered and unbuffered modes
- **Thread-safe**: MPMC (Multiple Producer Multiple Consumer) support with mutex-based synchronization
- **Efficient ring buffer**: O(1) send/receive operations for buffered channels
- **Rendezvous semantics**: True synchronous communication for unbuffered channels
- **Graceful shutdown**: Proper close semantics allowing receivers to drain buffered data

## Requirements

- Zig 0.15.2 or later

## Installation

### Using Zig Package Manager

Add zchan to your `build.zig.zon`:

```zig
.dependencies = .{
    .zchan = .{
        .url = "https://github.com/<your-org>/zchan/archive/<commit-hash>.tar.gz",
        .hash = "<hash>",
    },
},
```

Then in your `build.zig`:

```zig
const zchan = b.dependency("zchan", .{
    .target = target,
    .optimize = optimize,
});
exe.root_module.addImport("zchan", zchan.module("zchan"));
```

### Manual Installation

Clone this repository and add it as a module in your `build.zig`:

```zig
const zchan_mod = b.addModule("zchan", .{
    .root_source_file = b.path("path/to/zchan/src/root.zig"),
});
exe.root_module.addImport("zchan", zchan_mod);
```

## Usage

### Buffered Channel Example

```zig
const std = @import("std");
const zchan = @import("zchan");

pub fn main() !void {
    var gpa = std.heap.GeneralPurposeAllocator(.{}){};
    defer _ = gpa.deinit();
    const allocator = gpa.allocator();

    // Create a buffered channel with capacity 5
    var ch = try zchan.Channel(i32).init(allocator, 5);
    defer ch.deinit();

    // Send values (non-blocking while buffer not full)
    try ch.send(1);
    try ch.send(2);
    try ch.send(3);

    std.debug.print("Channel length: {}, capacity: {}\n", .{ ch.len(), ch.cap() });

    // Receive values (non-blocking while buffer not empty)
    const v1 = try ch.receive();
    const v2 = try ch.receive();
    std.debug.print("Received: {}, {}\n", .{ v1, v2 });
}
```

### Unbuffered Channel Example (Rendezvous)

```zig
const std = @import("std");
const zchan = @import("zchan");

pub fn main() !void {
    var gpa = std.heap.GeneralPurposeAllocator(.{}){};
    defer _ = gpa.deinit();
    const allocator = gpa.allocator();

    // Create an unbuffered channel (capacity = 0)
    var ch = try zchan.Channel([]const u8).init(allocator, 0);
    defer ch.deinit();

    const Sender = struct {
        fn run(channel: *zchan.Channel([]const u8)) void {
            channel.send("Hello!") catch unreachable;
        }
    };

    const sender = try std.Thread.spawn(.{}, Sender.run, .{&ch});
    defer sender.join();

    // This will block until sender is ready (rendezvous)
    const msg = try ch.receive();
    std.debug.print("Received: {s}\n", .{msg});
}
```

### Producer-Consumer Pattern

```zig
const std = @import("std");
const zchan = @import("zchan");

pub fn main() !void {
    var gpa = std.heap.GeneralPurposeAllocator(.{}){};
    defer _ = gpa.deinit();
    const allocator = gpa.allocator();

    var ch = try zchan.Channel(usize).init(allocator, 10);
    defer ch.deinit();

    const Producer = struct {
        fn run(channel: *zchan.Channel(usize)) void {
            var i: usize = 0;
            while (i < 100) : (i += 1) {
                channel.send(i) catch unreachable;
            }
            channel.close();
        }
    };

    const Consumer = struct {
        fn run(channel: *zchan.Channel(usize)) void {
            var sum: usize = 0;
            while (true) {
                const value = channel.receive() catch break;
                sum += value;
            }
            std.debug.print("Sum: {}\n", .{sum});
        }
    };

    const producer = try std.Thread.spawn(.{}, Producer.run, .{&ch});
    const consumer = try std.Thread.spawn(.{}, Consumer.run, .{&ch});

    producer.join();
    consumer.join();
}
```

## API Reference

### `Channel(comptime T: type)`

Generic channel type.

#### Methods

- `init(allocator: Allocator, capacity: usize) !Channel(T)` - Create a new channel
  - `capacity = 0`: Unbuffered channel (synchronous rendezvous)
  - `capacity > 0`: Buffered channel (asynchronous)

- `deinit(self: *Channel(T)) void` - Clean up channel resources

- `send(self: *Channel(T), value: T) !void` - Send a value to the channel
  - Returns `ChannelError.ChannelClosed` if channel is closed
  - Blocks if buffer is full (buffered) or until receiver is ready (unbuffered)

- `receive(self: *Channel(T)) !T` - Receive a value from the channel
  - Returns `ChannelError.ChannelClosed` if channel is closed and empty
  - Blocks if buffer is empty (buffered) or until sender is ready (unbuffered)

- `close(self: *Channel(T)) void` - Close the channel
  - Idempotent (safe to call multiple times)
  - Wakes up all waiting senders and receivers
  - Receivers can still drain buffered data after close

- `isClosed(self: *const Channel(T)) bool` - Check if channel is closed

- `len(self: *const Channel(T)) usize` - Get current number of elements in buffer

- `cap(self: *const Channel(T)) usize` - Get channel capacity

### Error Types

- `ChannelError.ChannelClosed` - Channel is closed

## Building and Testing

```bash
# Run tests
zig build test

# Build examples
zig build

# Run example
zig build run-example

# Format code
zig fmt src/ examples/
```

## Design

zchan implements CSP-style channels similar to Go's channels and Rust's crossbeam channels:

- **Buffered channels** (capacity > 0) use a ring buffer for efficient O(1) operations
- **Unbuffered channels** (capacity = 0) implement true rendezvous synchronization
- Thread synchronization uses Zig's `std.Thread.Mutex` and `std.Thread.Condition`
- Memory is allocated once during initialization for predictable performance

### Performance Characteristics

- **Buffered mode**:
  - Send/receive: O(1) when buffer has space/data
  - Memory: `capacity * sizeof(T)` allocated upfront

- **Unbuffered mode**:
  - Send/receive: Depends on thread scheduler (sub-microsecond typical)
  - Memory: Minimal (single rendezvous slot)

### Thread Safety

- All operations are thread-safe (MPMC)
- No data races (protected by mutex)
- Proper wake-up semantics (no thundering herd)

## Limitations

- Currently only blocking API (no `trySend`/`tryReceive` or timeout support)
- No `select` support for multiple channels
- Unbuffered channels work best with paired send/receive (not optimized for many-to-many)

## Contributing

Contributions are welcome! Please ensure:
- All tests pass (`zig build test`)
- Code is formatted (`zig fmt`)
- New features include tests

## License

[Add your license here]

## References

- [Go Channels](https://go.dev/ref/spec#Channel_types)
- [Rust crossbeam-channel](https://github.com/crossbeam-rs/crossbeam/tree/master/crossbeam-channel)
- [CSP by Tony Hoare](https://en.wikipedia.org/wiki/Communicating_sequential_processes)
