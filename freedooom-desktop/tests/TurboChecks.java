package com.freedooom.tv;

import java.io.BufferedReader;
import java.io.File;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

/** The turbo engine against a far, slow and unreliable server. Every byte is checked. Run with -ea. */
public final class TurboChecks {
    /** A film of any size whose bytes follow from their position. */
    static final class Origin implements AutoCloseable {
        final ServerSocket socket = new ServerSocket(0, 200, InetAddress.getByName("127.0.0.1"));
        final long length;
        final AtomicInteger requests = new AtomicInteger(), open = new AtomicInteger(), peak = new AtomicInteger();
        volatile int waitMs = 0, handshakeMs = 0, freezeEvery = 0, dropEvery = 0, maxConnections = 0;
        volatile long bytesPerSec = 0;
        volatile boolean ranges = true;
        volatile int salt = 0;

        Origin(long length) throws IOException {
            this.length = length;
            Thread t = new Thread(() -> {
                while (!socket.isClosed()) {
                    try {
                        Socket s = socket.accept();
                        Thread h = new Thread(() -> serve(s));
                        h.setDaemon(true);
                        h.start();
                    } catch (IOException e) { return; }
                }
            });
            t.setDaemon(true);
            t.start();
        }

        String url(String name) { return "http://127.0.0.1:" + socket.getLocalPort() + "/" + name; }

        static byte at(long pos, int salt) {
            long x = pos * 0x9E3779B97F4A7C15L + salt;
            return (byte) (x >>> 40 ^ x >>> 17);
        }

        private void serve(Socket s) {
            int now = open.incrementAndGet();
            peak.accumulateAndGet(now, Math::max);
            try (s) {
                s.setTcpNoDelay(true);
                var in = new BufferedReader(new InputStreamReader(s.getInputStream()));
                OutputStream out = s.getOutputStream();
                if (handshakeMs > 0) Thread.sleep(handshakeMs);
                while (true) {
                    String line = in.readLine();
                    if (line == null) return;
                    long from = 0, to = length - 1;
                    boolean range = false;
                    while (!(line = in.readLine()).isEmpty()) {
                        if (line.toLowerCase().startsWith("range: bytes=")) {
                            String[] r = line.substring(13).split("-", 2);
                            from = Long.parseLong(r[0]);
                            if (!r[1].isEmpty()) to = Math.min(to, Long.parseLong(r[1]));
                            range = true;
                        }
                    }
                    int n = requests.incrementAndGet();
                    if (waitMs > 0) Thread.sleep(waitMs);
                    if (maxConnections > 0 && open.get() > maxConnections) {
                        out.write("HTTP/1.1 429 Slow Down\r\nContent-Length: 0\r\n\r\n".getBytes());
                        continue;
                    }
                    if (!ranges || !range) { from = 0; to = length - 1; }
                    out.write(((ranges && range ? "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes " + from + "-" + to + "/" + length
                        : "HTTP/1.1 200 OK") + "\r\nContent-Length: " + (to - from + 1) + "\r\n\r\n").getBytes());
                    byte[] b = new byte[32 * 1024];
                    long t0 = System.nanoTime(), sent = 0;
                    boolean freeze = freezeEvery > 0 && n % freezeEvery == 0, drop = dropEvery > 0 && n % dropEvery == 0;
                    for (long p = from; p <= to;) {
                        int k = (int) Math.min(b.length, to - p + 1);
                        for (int i = 0; i < k; i++) b[i] = at(p + i, salt);
                        out.write(b, 0, k);
                        p += k;
                        sent += k;
                        if (sent > 40_000 && freeze) Thread.sleep(30_000);
                        if (sent > 40_000 && drop) return;
                        if (bytesPerSec > 0) {
                            long due = sent * 1_000_000_000L / bytesPerSec - (System.nanoTime() - t0);
                            if (due > 2_000_000L) Thread.sleep(due / 1_000_000L);
                        }
                    }
                }
            } catch (IOException | InterruptedException ignored) {
            } finally {
                open.decrementAndGet();
            }
        }

        @Override public void close() throws IOException { socket.close(); }
    }

    static void check(TurboFile f, long at, int size, int salt) throws IOException {
        byte[] b = new byte[size];
        try (TurboFile.Reader r = f.reader(at)) {
            int got = 0;
            while (got < size) {
                int n = r.read(b, got, Math.min(48_000, size - got));
                if (n < 0) break;
                got += n;
            }
            long expect = Math.min(size, f.length() - at);
            if (got != expect) throw new AssertionError("Got " + got + " of " + expect + " at " + at);
            for (int i = 0; i < got; i++) {
                if (b[i] != Origin.at(at + i, salt)) throw new AssertionError("Wrong byte at " + (at + i));
            }
        }
    }

    static TurboCache cache(File dir) {
        return new TurboCache(dir, 3L << 30, 48, new TurboFile.Tuning());
    }

    static void straightThrough(File dir) throws Exception {
        try (var o = new Origin(70L * 1024 * 1024 + 12_345)) {
            o.waitMs = 60;
            TurboCache c = cache(dir);
            TurboFile f = c.get(o.url("a.mkv"), Map.of());
            check(f, 0, (int) o.length, 0);          // ends in the middle of a block
            int before = o.requests.get();
            check(f, 5_000_001, 30_000_000, 0);       // going back must not touch the network
            assert o.requests.get() == before : "Data that was already here was downloaded again";
            check(f, o.length - 77, 5000, 0);
            c.close();
        }
    }

    static void unreliable(File dir) throws Exception {
        try (var o = new Origin(4_000_000_123L)) {
            o.waitMs = 40;
            o.freezeEvery = 9;
            o.dropEvery = 7;
            TurboCache c = cache(dir);
            TurboFile f = c.get(o.url("b.mkv"), Map.of());
            Random rng = new Random(4);
            long worst = 0;
            for (int i = 0; i < 40; i++) {
                long t = System.nanoTime();
                check(f, (long) (rng.nextDouble() * (o.length - 100)), 50_000 + rng.nextInt(1_200_000), 0);
                worst = Math.max(worst, (System.nanoTime() - t) / 1_000_000);
            }
            check(f, 1_000_000_007L, 25_000_000, 0);
            assert worst < 6000 : "A skip took " + worst + " ms on a server that freezes and drops connections";
            c.close();
        }
    }

    /** The TV's case: less memory than film, several reads at once. */
    static void littleMemory() throws Exception {
        try (var o = new Origin(900_000_000L)) {
            o.waitMs = 5;
            var c = new TurboCache(null, 0, 28, new TurboFile.Tuning());
            TurboFile f = c.get(o.url("c.mkv"), Map.of());
            check(f, 100_000_000L, 90_000_000, 0);
            ExecutorService pool = Executors.newFixedThreadPool(3);
            List<Future<?>> all = new ArrayList<>();
            for (int k = 0; k < 3; k++) {
                int seed = k;
                all.add(pool.submit(() -> {
                    Random rng = new Random(seed);
                    for (int i = 0; i < 15; i++) check(f, (long) (rng.nextDouble() * 890_000_000L), 700_000, 0);
                    return null;
                }));
            }
            for (var x : all) x.get();
            pool.shutdown();
            c.close();
        }
    }

    static void politeWhenRefused(File dir) throws Exception {
        try (var o = new Origin(400_000_000L)) {
            o.waitMs = 20;
            o.maxConnections = 5;
            TurboCache c = cache(dir);
            TurboFile f = c.get(o.url("d.mkv"), Map.of());
            check(f, 50_000_000L, 30_000_000, 0);
            int before = o.requests.get();
            check(f, 300_000_000L, 20_000_000, 0);
            assert o.requests.get() - before < 200 : "Kept hammering a server that said to slow down";
            c.close();
        }
        try (var o = new Origin(30_000_000L)) {
            o.ranges = false;
            TurboCache c = cache(dir);
            boolean refused = false;
            try { refused = c.get(o.url("e.mkv"), Map.of()) == null; } catch (IOException e) { refused = true; }
            assert refused && c.get(o.url("e.mkv"), Map.of()) == null : "A server without ranges must use the plain path";
            c.close();
        }
    }

    static void twoServers(File dir) throws Exception {
        try (var a = new Origin(600_000_000L); var b = new Origin(600_000_000L); var wrong = new Origin(600_000_000L)) {
            a.bytesPerSec = b.bytesPerSec = 400_000;
            a.waitMs = b.waitMs = 30;
            wrong.salt = 99; // same size, different film
            TurboCache c = cache(dir);
            TurboFile f = c.get(a.url("f.mkv"), Map.of());
            f.addMirror(b.url("f.mkv"), Map.of());
            f.addMirror(wrong.url("f.mkv"), Map.of());
            Thread.sleep(700);
            check(f, 200_000_000L, 40_000_000, 0);
            assert b.requests.get() > 5 : "The second server was not used";
            assert wrong.requests.get() == 1 : "A server with a different film must only be sampled";
            c.close();
        }
    }

    /** Hovering over the timeline brings the data in before the click. */
    static void hints(File dir) throws Exception {
        try (var o = new Origin(3_000_000_000L)) {
            o.waitMs = 300;
            o.handshakeMs = 500;
            TurboCache c = cache(dir);
            TurboFile f = c.get(o.url("g.mkv"), Map.of());
            f.setDuration(3000);
            check(f, 10_000_000L, 3_000_000, 0);
            f.hintTime(2000);
            Thread.sleep(1500);
            long t = System.nanoTime();
            check(f, 2_000_000_000L, 1_000_000, 0);
            long ms = (System.nanoTime() - t) / 1_000_000; // one trip to this server takes 300
            assert ms < 250 : "A hinted skip took " + ms + " ms";
            c.close();
            String[] left = dir.list();
            assert left.length == 0 : "Film files stay on the disk after closing: " + left.length;
        }
    }

    interface Check { void run() throws Exception; }

    public static void main(String[] args) throws Exception {
        File dir = Files.createTempDirectory("turbo-checks").toFile();
        ExecutorService pool = Executors.newCachedThreadPool();
        List<Future<?>> all = new ArrayList<>();
        Map<String, Check> checks = new java.util.LinkedHashMap<>();
        int[] n = {0};
        checks.put("straight through", () -> straightThrough(sub(dir, "1")));
        checks.put("unreliable server", () -> unreliable(sub(dir, "2")));
        checks.put("little memory", TurboChecks::littleMemory);
        checks.put("refusals", () -> politeWhenRefused(sub(dir, "3")));
        checks.put("two servers", () -> twoServers(sub(dir, "4")));
        checks.put("hints", () -> hints(sub(dir, "5")));
        for (var e : checks.entrySet()) {
            if (args.length > 0 && !e.getKey().contains(args[0])) continue;
            all.add(pool.submit(() -> {
                long t = System.nanoTime();
                try {
                    e.getValue().run();
                    System.out.printf("PASS %s (%.1f s)%n", e.getKey(), (System.nanoTime() - t) / 1e9);
                } catch (Throwable x) {
                    System.out.println("FAIL " + e.getKey() + ": " + x);
                    x.printStackTrace(System.out);
                    n[0]++;
                }
                return null;
            }));
        }
        for (var f : all) f.get();
        for (File d : dir.listFiles()) { for (File x : d.listFiles()) x.delete(); d.delete(); }
        dir.delete();
        if (n[0] > 0) System.exit(1);
        System.out.println("Turbo engine: every byte correct on far, frozen, dropping and refusing servers");
        System.exit(0);
    }

    private static File sub(File dir, String name) { return new File(dir, name); }
}
