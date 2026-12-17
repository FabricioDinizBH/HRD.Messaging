using System.Diagnostics;
using Xunit;

namespace HRD.Messaging.Tests;

public static class DockerAvailability
{
    public static bool IsAvailable { get; } = Probe();

    private static bool Probe()
    {
        try
        {
            using var process = new Process();
            process.StartInfo = new ProcessStartInfo
            {
                FileName = "docker",
                Arguments = "info",
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false,
                CreateNoWindow = true
            };
            if (!process.Start()) return false;
            if (!process.WaitForExit(20_000))
            {
                try { process.Kill(entireProcessTree: true); } catch { }
                return false;
            }
            return process.ExitCode == 0;
        }
        catch
        {
            return false;
        }
    }
}

public sealed class DockerFactAttribute : FactAttribute
{
    public DockerFactAttribute()
    {
        if (DockerAvailability.IsAvailable) return;
        // GitHub Actions sets GITHUB_ACTIONS. A skip there would make the workflow succeed
        // without exercising RabbitMQ, Kafka, or LocalStack, so the test runs and fails instead.
        if (string.Equals(Environment.GetEnvironmentVariable("GITHUB_ACTIONS"), "true", StringComparison.OrdinalIgnoreCase)
            || string.Equals(Environment.GetEnvironmentVariable("HRD_REQUIRE_INTEGRATION_TESTS"), "true", StringComparison.OrdinalIgnoreCase))
            return;
        Skip = "Docker is not available, so this broker integration test was not executed.";
    }
}

internal static class AsyncWait
{
    public static Task Until(Func<bool> condition, TimeSpan timeout) =>
        UntilAsync(() => Task.FromResult(condition()), timeout);

    public static async Task UntilAsync(Func<Task<bool>> condition, TimeSpan timeout)
    {
        var deadline = DateTimeOffset.UtcNow + timeout;
        while (!await condition())
        {
            if (DateTimeOffset.UtcNow >= deadline)
                throw new TimeoutException("The condition was not met before the timeout.");
            await Task.Delay(100);
        }
    }
}
