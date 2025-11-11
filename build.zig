const std = @import("std");

/// zchan - CSP-style Channel library for Zig
/// This build configuration exposes the library module and provides example executables.
pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});

    // Library module - this is what users will import
    const mod = b.addModule("zchan", .{
        .root_source_file = b.path("src/root.zig"),
        .target = target,
    });

    // Example: basic_usage
    const basic_usage_exe = b.addExecutable(.{
        .name = "basic_usage",
        .root_module = b.createModule(.{
            .root_source_file = b.path("examples/basic_usage.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "zchan", .module = mod },
            },
        }),
    });
    b.installArtifact(basic_usage_exe);

    // Run step for examples
    const run_basic_step = b.step("run-example", "Run basic usage example");
    const run_basic_cmd = b.addRunArtifact(basic_usage_exe);
    run_basic_step.dependOn(&run_basic_cmd.step);
    run_basic_cmd.step.dependOn(b.getInstallStep());

    // Test executable for the library module
    const mod_tests = b.addTest(.{
        .root_module = mod,
    });

    const run_mod_tests = b.addRunArtifact(mod_tests);

    // Test step
    const test_step = b.step("test", "Run library tests");
    test_step.dependOn(&run_mod_tests.step);
}
