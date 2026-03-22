/*
 * Copyright 2026 Mitsutoshi Nakano
 */
package org.example;

import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.management.ManagementFactory;
import java.util.Arrays;
import java.util.Scanner;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Executes external commands with timeout and cleanup controls.
 *
 * <p>The implementation focuses on safe process shutdown and bounded
 * background work.
 */
public class FindLeaks implements AutoCloseable {
  /** Timeout for process termination checks in milliseconds. */
  static final long PROCESS_TERMINATION_TIMEOUT_MILLIS = 200;

  /** Timeout for command completion in milliseconds. */
  static final long PROCESS_COMPLETION_TIMEOUT_MILLIS = 2000;

  /** Timeout for closing child stdin in milliseconds. */
  static final long STDIN_CLOSE_TIMEOUT_MILLIS = 200;

  /** Timeout for executor shutdown in milliseconds. */
  static final long EXECUTOR_TERMINATION_TIMEOUT_MILLIS = 2000;

  /** Timeout for stdout and stderr reads in milliseconds. */
  static final long STREAM_READ_TIMEOUT_MILLIS = 2000;

  /**
   * Reads all text lines from one stream.
   */
  static class StreamEater implements Callable<String> {
    /** Input stream to read. */
    final private InputStream inputStream;

    /**
     * Creates a stream reader task.
     *
     * @param inputStream source stream from a child process
     */
    StreamEater(InputStream inputStream) {
      this.inputStream = inputStream;
    }

    /**
     * Reads the full stream as UTF-8 text.
     *
     * @return all lines joined in one string
     * @throws IOException if stream reading fails
     */
    @Override
    public String call() throws IOException {
      try (
        BufferedInputStream bufferedInputStream = new BufferedInputStream(inputStream);
        Scanner scanner = new Scanner(bufferedInputStream, "UTF-8")
      ) {
        StringBuilder builder = new StringBuilder();
        while (scanner.hasNextLine()) {
          builder.append(scanner.nextLine());
        }
        return builder.toString();
      }
    }
  }

  /**
   * Closes a process stdin stream.
   */
  static class StdinCloser implements Callable<Void> {
    /** Stream to close. */
    final private OutputStream outputStream;

    /**
     * Creates a closer task.
     *
     * @param outputStream process stdin stream
     */
    StdinCloser(OutputStream outputStream) {
      this.outputStream = outputStream;
    }

    /**
     * Closes the stream.
     *
     * @return null
     * @throws IOException if close fails
     */
    @Override
    public Void call() throws IOException {
      outputStream.close();
      return null;
    }
  }

  /** Executor for stdin close and stream read tasks. */
  ExecutorService executor = new ThreadPoolExecutor(2, 2,
    0L, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(256),
    new ThreadPoolExecutor.CallerRunsPolicy());

  /**
   * Logs executor state for diagnostics.
   *
   * @param phase lifecycle label used in log output
   */
  void logExecutorState(String phase) {
    ThreadPoolExecutor threadPoolExecutor = (ThreadPoolExecutor) executor;
    System.err.println(
      phase
      + ": poolSize=" + threadPoolExecutor.getPoolSize()
      + ", active=" + threadPoolExecutor.getActiveCount()
      + ", queued=" + threadPoolExecutor.getQueue().size()
      + ", completed=" + threadPoolExecutor.getCompletedTaskCount()
      + ", terminated=" + threadPoolExecutor.isTerminated()
    );
  }

  /**
   * Returns a compact identity string for a process.
   *
   * @param process process instance
   * @return identity with class, hash, and pid when available
   */
  String processIdentity(Process process) {
    StringBuilder identity = new StringBuilder(
      process.getClass().getName()
      + "@"
      + Integer.toHexString(System.identityHashCode(process))
    );
    try {
      Object pid = Process.class.getMethod("pid").invoke(process);
      identity.append(" pid=").append(String.valueOf(pid));
    } catch (ReflectiveOperationException | SecurityException ignored) {
      // pid() may not exist or be accessible depending on Java/runtime policies.
    }
    return identity.toString();
  }

  /**
   * Logs thread dump hints for troubleshooting.
   *
   * @param phase context label included in the log
   */
  void logThreadDumpHint(String phase) {
    String runtimeName = ManagementFactory.getRuntimeMXBean().getName();
    String pidHint = runtimeName;
    int separator = runtimeName.indexOf('@');
    if (separator > 0) {
      pidHint = runtimeName.substring(0, separator);
    }
    System.err.println(
      phase
      + ": capture JVM thread dump with jcmd "
      + pidHint
      + " Thread.print or kill -3 "
      + pidHint
    );
  }

  /**
   * Runs one command and returns captured stdout.
   *
   * <p>Captured stderr is printed to the parent stderr stream.
   *
   * @param args command and arguments
   * @return captured stdout text
   * @throws IOException if process or stream operations fail
   * @throws InterruptedException if the current thread is interrupted
   */
  String runCommand(String[] args) throws IOException, InterruptedException {
    ProcessBuilder processBuilder = new ProcessBuilder(Arrays.asList(args));
    Process  process = null;
    try {
      process = processBuilder.start();
      try (
        OutputStream outputStream = process.getOutputStream();
        InputStream errStream = process.getErrorStream();
        InputStream inputStream = process.getInputStream()
      ) {
        Future<?> stdinClose = executor.submit(new StdinCloser(outputStream));
        try {
          stdinClose.get(STDIN_CLOSE_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
          stdinClose.cancel(true);
          process.destroyForcibly();
          if (process.waitFor(PROCESS_TERMINATION_TIMEOUT_MILLIS,
            TimeUnit.MILLISECONDS) == false) {
            System.err.println(
              "process still alive after stdin close timeout force termination: "
              + processIdentity(process)
            );
            logThreadDumpHint("stdin close timeout diagnostics");
          }
          throw new IOException("stdin close timeout: " + processIdentity(process), e);
        } catch (ExecutionException e) {
          Throwable cause = e.getCause();
          if (cause instanceof IOException) {
            throw (IOException) cause;
          }
          throw new IOException("stdin close failed: " + processIdentity(process), cause);
        }
        Future<String> out = executor.submit(new StreamEater(inputStream));
        Future<String> err = executor.submit(new StreamEater(errStream));
        if (process.waitFor(PROCESS_COMPLETION_TIMEOUT_MILLIS,
          TimeUnit.MILLISECONDS) == false) {
          throw new IOException(
            "process completion timeout: " + processIdentity(process)
          );
        }
        final String errText;
        try {
          errText = err.get(STREAM_READ_TIMEOUT_MILLIS,
            TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
          out.cancel(true);
          err.cancel(true);
          throw new IOException(
            "stderr read timeout after process completion: "
            + processIdentity(process),
            e
          );
        } catch (ExecutionException e) {
          out.cancel(true);
          err.cancel(true);
          throw new IOException(
            "stderr read failed after process completion: "
            + processIdentity(process),
            e.getCause() != null ? e.getCause() : e
          );
        }
        System.err.print(errText);
        try {
          return out.get(STREAM_READ_TIMEOUT_MILLIS,
            TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
          out.cancel(true);
          err.cancel(true);
          throw new IOException(
            "stdout read timeout after process completion: "
            + processIdentity(process),
            e
          );
        } catch (ExecutionException e) {
          out.cancel(true);
          err.cancel(true);
          throw new IOException(
            "stdout read failed after process completion: "
            + processIdentity(process),
            e.getCause() != null ? e.getCause() : e
          );
        }
      }
    } finally {
      if (process != null) {
        process.destroy();
        try {
          if (process.waitFor(PROCESS_TERMINATION_TIMEOUT_MILLIS,
            TimeUnit.MILLISECONDS) == false) {
            System.err.println(
              "process graceful termination timeout; forcing destroy: " + processIdentity(process)
            );
            process.destroyForcibly();
            if (process.waitFor(PROCESS_TERMINATION_TIMEOUT_MILLIS,
              TimeUnit.MILLISECONDS) == false) {
              System.err.println(
                "process force termination timeout; process may still be running: "
                + processIdentity(process)
              );
              logThreadDumpHint("process termination timeout diagnostics");
            }
          }
        } catch (InterruptedException e) {
          System.err.println(
            "process termination interrupted; forcing destroy: " + processIdentity(process)
          );
          process.destroyForcibly();
          try {
            if (process.waitFor(PROCESS_TERMINATION_TIMEOUT_MILLIS,
              TimeUnit.MILLISECONDS) == false) {
              System.err.println(
                "process still alive after interrupted force termination: "
                + processIdentity(process)
              );
              logThreadDumpHint("interrupted process termination diagnostics");
            }
          } catch (InterruptedException e2) {
            e.addSuppressed(e2);
          }
          Thread.currentThread().interrupt();
          throw e;
        }
      }
    }
  }

  /**
   * Requests immediate executor shutdown.
   *
   * @throws InterruptedException if the current thread is interrupted
   */
  void shutdownNow() throws InterruptedException {
    executor.shutdownNow();
    if (executor.awaitTermination(EXECUTOR_TERMINATION_TIMEOUT_MILLIS,
      TimeUnit.MILLISECONDS) == false) {
      System.err.println("Executor did not terminate");
      logExecutorState("shutdownNow timeout");
      logThreadDumpHint("executor shutdownNow timeout diagnostics");
    }
  }

  /**
   * Shuts down this instance and its executor.
   *
   * @throws InterruptedException if the current thread is interrupted
   */
  @Override
  public void close() throws InterruptedException {
    executor.shutdown();
    try {
      if (executor.awaitTermination(EXECUTOR_TERMINATION_TIMEOUT_MILLIS,
        TimeUnit.MILLISECONDS) == false) {
        logExecutorState("graceful shutdown timeout");
        shutdownNow();
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      try {
        shutdownNow();
      } catch (InterruptedException e2) {
        e.addSuppressed(e2);
        Thread.currentThread().interrupt();
      }
      throw e;
    } finally {
      if (executor.isTerminated() == false) {
        System.err.println("executor may still be running");
        logExecutorState("close final state");
        logThreadDumpHint("executor close final state diagnostics");
      }
    }
  }

  /**
   * Entry point for repeated command execution.
   *
   * <p>If args are empty, a local curl command is used.
   *
   * @param args command and arguments
   * @throws InterruptedException if the current thread is interrupted
   * @throws IOException if process or stream operations fail
   */
  public static void main(String[] args)
  throws InterruptedException, IOException {
    if (args == null || args.length == 0) {
      args = new String[] { "curl", "-s", "file:///proc/uptime" };
    }
    try (FindLeaks finder = new FindLeaks()) {
      for (long l = 0; l < Long.MAX_VALUE; l++) {
        String result = finder.runCommand(args);
        System.out.println(result);
      }
    }
  }
}
