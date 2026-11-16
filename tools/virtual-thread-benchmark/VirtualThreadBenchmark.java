import com.sun.management.OperatingSystemMXBean;

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadMXBean;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Standalone microbenchmark: the same blocking task (Thread.sleep) is run with
 * a bounded platform-thread pool and with one virtual thread per task.
 *
 * <p>Latency is measured from a common run start, before submission, to task
 * completion. For the platform pool this includes queue wait; for virtual
 * threads it includes virtual-thread creation. It is an end-to-end task
 * latency, not a pure CPU benchmark. Sleep-based work is intentionally
 * I/O-like: it yields, so virtual threads can overlap without a huge platform
 * pool. CPU-bound work would tell a different story.</p>
 *
 * <p>No external dependencies; compile with javac 21 and run with java 21.</p>
 */
public final class VirtualThreadBenchmark {

    private static final long MIB = 1024L * 1024L;

    private VirtualThreadBenchmark() {
    }

    public static void main(String[] args) throws Exception {
        Options options;
        try {
            options = Options.parse(args);
        } catch (IllegalArgumentException ex) {
            System.err.println("error: " + ex.getMessage());
            System.err.println();
            printUsage();
            System.exit(2);
            return;
        }
        if (options.help) {
            printUsage();
            return;
        }

        System.out.println("# Virtual-thread vs platform-thread microbenchmark");
        System.out.printf(Locale.ROOT,
                "%nJava %s, %d available processors, task = Thread.sleep(%d ms)%n",
                System.getProperty("java.version"),
                Runtime.getRuntime().availableProcessors(),
                options.blockMs);
        System.out.printf(Locale.ROOT,
                "tasks/run=%d, platformThreads=%d, measuredRuns=%d, warmupRuns=%d%n%n",
                options.tasks, options.platformThreads, options.runs, options.warmupRuns);

        for (int i = 0; i < options.warmupRuns; i++) {
            RunResult warmup = execute("platform", options.tasks, options.blockMs,
                    options.platformThreads, -1);
            System.out.printf(Locale.ROOT,
                    "warmup platform run=%d wall=%.1f ms throughput=%.0f tasks/s%n",
                    i + 1, warmup.wallNanos / 1_000_000.0, warmup.throughput);
            RunResult virtualWarmup = execute("virtual", options.tasks, options.blockMs,
                    options.platformThreads, -1);
            System.out.printf(Locale.ROOT,
                    "warmup virtual  run=%d wall=%.1f ms throughput=%.0f tasks/s%n",
                    i + 1, virtualWarmup.wallNanos / 1_000_000.0, virtualWarmup.throughput);
        }
        if (options.warmupRuns > 0) {
            System.out.println();
        }

        List<RunResult> results = new ArrayList<>();
        for (int run = 1; run <= options.runs; run++) {
            results.add(execute("platform", options.tasks, options.blockMs,
                    options.platformThreads, run));
            results.add(execute("virtual", options.tasks, options.blockMs,
                    options.platformThreads, run));
        }

        System.out.println("| mode | run | wall ms | throughput (tasks/s) | p50 ms | p95 ms | p99 ms "
                + "| process CPU s | CPU/wall % | heap delta MiB | peak JVM threads | virtual tasks | platform tasks |");
        System.out.println("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|");
        for (RunResult result : results) {
            System.out.printf(Locale.ROOT,
                    "| %s | %d | %.1f | %.0f | %.2f | %.2f | %.2f | %.3f | %.1f | %+.1f | %d | %d | %d |%n",
                    result.mode,
                    result.run,
                    result.wallNanos / 1_000_000.0,
                    result.throughput,
                    result.p50Ms,
                    result.p95Ms,
                    result.p99Ms,
                    result.cpuNanos / 1_000_000_000.0,
                    result.cpuUtilizationPercent,
                    result.heapDeltaBytes / (double) MIB,
                    result.peakThreads,
                    result.virtualTasks,
                    result.platformTasks);
        }

        System.out.println();
        System.out.println("## Summary (median of measured runs)");
        System.out.println();
        System.out.println("| mode | median wall ms | median throughput (tasks/s) | median p99 ms |");
        System.out.println("|---|---:|---:|---:|");
        printModeSummary(results, "platform");
        printModeSummary(results, "virtual");
        System.out.println();
        System.out.println("Notes: CPU/wall can exceed 100% because it is process CPU time across cores.");
        System.out.println("heap delta is approximate (no forced GC); peak JVM threads excludes virtual threads.");
        System.out.println("For sleep-based work, virtual threads overlap cheaply; this is not a claim about CPU-bound throughput.");
    }

    private static void printModeSummary(List<RunResult> results, String mode) {
        List<RunResult> selected = results.stream().filter(result -> result.mode.equals(mode)).toList();
        double medianWallMs = median(selected.stream().mapToDouble(result -> result.wallNanos / 1_000_000.0).toArray());
        double medianThroughput = median(selected.stream().mapToDouble(result -> result.throughput).toArray());
        double medianP99Ms = median(selected.stream().mapToDouble(result -> result.p99Ms).toArray());
        System.out.printf(Locale.ROOT, "| %s | %.1f | %.0f | %.2f |%n",
                mode, medianWallMs, medianThroughput, medianP99Ms);
    }

    private static double median(double[] values) {
        if (values.length == 0) {
            return 0.0;
        }
        double[] sorted = values.clone();
        Arrays.sort(sorted);
        int middle = sorted.length / 2;
        if (sorted.length % 2 == 0) {
            return (sorted[middle - 1] + sorted[middle]) / 2.0;
        }
        return sorted[middle];
    }

    private static RunResult execute(String mode, int tasks, long blockMs, int platformThreads, int run) {
        boolean virtual = "virtual".equals(mode);
        ExecutorService executor = virtual
                ? Executors.newThreadPerTaskExecutor(
                        Thread.ofVirtual().name("bench-vthread-", 1).factory())
                : Executors.newFixedThreadPool(
                        platformThreads, Thread.ofPlatform().name("bench-platform-", 1).factory());

        Runtime runtime = Runtime.getRuntime();
        ThreadMXBean threadBean = ManagementFactory.getThreadMXBean();
        com.sun.management.OperatingSystemMXBean osBean =
                (com.sun.management.OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();

        long heapBefore = runtime.totalMemory() - runtime.freeMemory();
        long cpuBefore = osBean.getProcessCpuTime();
        threadBean.resetPeakThreadCount();

        long[] latencies = new long[tasks];
        AtomicInteger virtualTasks = new AtomicInteger();
        AtomicInteger platformTasks = new AtomicInteger();
        long runStart = System.nanoTime();

        for (int i = 0; i < tasks; i++) {
            final int index = i;
            executor.submit(() -> {
                if (Thread.currentThread().isVirtual()) {
                    virtualTasks.incrementAndGet();
                } else {
                    platformTasks.incrementAndGet();
                }
                try {
                    if (blockMs > 0) {
                        Thread.sleep(blockMs);
                    }
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                }
                latencies[index] = System.nanoTime() - runStart;
            });
        }

        executor.shutdown();
        try {
            if (!executor.awaitTermination(5, TimeUnit.MINUTES)) {
                executor.shutdownNow();
                throw new IllegalStateException(mode + " executor did not finish within 5 minutes");
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            executor.shutdownNow();
            throw new IllegalStateException("benchmark interrupted", ex);
        }

        long wallNanos = System.nanoTime() - runStart;
        long heapAfter = runtime.totalMemory() - runtime.freeMemory();
        long cpuAfter = osBean.getProcessCpuTime();
        long cpuNanos = Math.max(0L, cpuAfter - cpuBefore);
        int peakThreads = threadBean.getPeakThreadCount();

        long[] sorted = latencies.clone();
        Arrays.sort(sorted);
        double throughput = tasks / (wallNanos / 1_000_000_000.0);
        double cpuUtilization = wallNanos == 0 ? 0.0 : (cpuNanos / (double) wallNanos) * 100.0;

        return new RunResult(
                mode,
                run,
                wallNanos,
                throughput,
                percentileMs(sorted, 50.0),
                percentileMs(sorted, 95.0),
                percentileMs(sorted, 99.0),
                cpuNanos,
                cpuUtilization,
                heapAfter - heapBefore,
                peakThreads,
                virtualTasks.get(),
                platformTasks.get());
    }

    private static double percentileMs(long[] sortedNanos, double percentile) {
        if (sortedNanos.length == 0) {
            return 0.0;
        }
        int index = (int) Math.ceil(percentile / 100.0 * sortedNanos.length) - 1;
        index = Math.max(0, Math.min(sortedNanos.length - 1, index));
        return sortedNanos[index] / 1_000_000.0;
    }

    private static void printUsage() {
        System.out.println("""
                Usage: ./run.sh [options]

                  --tasks <n>             tasks per run (default: 20000)
                  --block-ms <n>          Thread.sleep duration per task (default: 10)
                  --platform-threads <n>  fixed pool size for platform mode (default: 200)
                  --runs <n>              measured runs per mode (default: 3)
                  --warmup <n>            warmup runs per mode (default: 1)
                  --help                  show this help

                Compile: javac -d out VirtualThreadBenchmark.java
                Run:     java -cp out VirtualThreadBenchmark
                """);
    }

    private record RunResult(
            String mode,
            int run,
            long wallNanos,
            double throughput,
            double p50Ms,
            double p95Ms,
            double p99Ms,
            long cpuNanos,
            double cpuUtilizationPercent,
            long heapDeltaBytes,
            int peakThreads,
            int virtualTasks,
            int platformTasks) {
    }

    private static final class Options {

        private int tasks = 20_000;
        private long blockMs = 10;
        private int platformThreads = 200;
        private int runs = 3;
        private int warmupRuns = 1;
        private boolean help;

        private static Options parse(String[] args) {
            Options options = new Options();
            for (String arg : args) {
                if ("--help".equals(arg) || "-h".equals(arg)) {
                    options.help = true;
                    continue;
                }
                String[] parts = arg.split("=", 2);
                if (parts.length != 2) {
                    throw new IllegalArgumentException("expected --name=value, got: " + arg);
                }
                switch (parts[0]) {
                    case "--tasks" -> options.tasks = positiveInt(parts[0], parts[1]);
                    case "--block-ms" -> options.blockMs = nonNegativeLong(parts[0], parts[1]);
                    case "--platform-threads" ->
                            options.platformThreads = positiveInt(parts[0], parts[1]);
                    case "--runs" -> options.runs = positiveInt(parts[0], parts[1]);
                    case "--warmup" -> options.warmupRuns = nonNegativeInt(parts[0], parts[1]);
                    default -> throw new IllegalArgumentException("unknown option: " + parts[0]);
                }
            }
            return options;
        }

        private static int positiveInt(String name, String value) {
            int parsed = nonNegativeInt(name, value);
            if (parsed == 0) {
                throw new IllegalArgumentException(name + " must be > 0");
            }
            return parsed;
        }

        private static int nonNegativeInt(String name, String value) {
            try {
                int parsed = Integer.parseInt(value);
                if (parsed < 0) {
                    throw new IllegalArgumentException(name + " must be >= 0");
                }
                return parsed;
            } catch (NumberFormatException ex) {
                throw new IllegalArgumentException(name + " must be an integer, got: " + value, ex);
            }
        }

        private static long nonNegativeLong(String name, String value) {
            try {
                long parsed = Long.parseLong(value);
                if (parsed < 0) {
                    throw new IllegalArgumentException(name + " must be >= 0");
                }
                return parsed;
            } catch (NumberFormatException ex) {
                throw new IllegalArgumentException(name + " must be an integer, got: " + value, ex);
            }
        }
    }
}
