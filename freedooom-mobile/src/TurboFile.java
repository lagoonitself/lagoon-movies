package com.freedooom.tv;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.net.URL;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * One remote film, downloaded once and shared by every read of it.
 *
 * The player opens a new request for each skip. Before this class each of those started from nothing: connections were
 * closed, downloaded data was thrown away, and a strict 14-piece window meant one slow connection held up the rest
 * (17 Mbps from a server that gives 115 to 167). Here
 *   - every byte that arrives stays in a block store, so going back, or a second look at the same place, costs nothing;
 *   - pieces are small next to the playhead, where the first bytes matter, and large far ahead, where the wait before
 *     each response would otherwise dominate;
 *   - a few connections stay free for skips, and a skip cancels downloads nobody needs any more;
 *   - a piece that will not arrive in time is raced or split, so no single connection can stop playback;
 *   - several servers with the same file are used together, each as much as it can deliver.
 */
final class TurboFile implements Closeable {
    static final int SLAB = 1024 * 1024;
    static final int SUB = 16 * 1024; // 64 per slab, so what a slab holds fits in one long
    private static final int SUBS = SLAB / SUB;
    private static final int READ_TIMEOUT_MS = 8000;

    /** How hard to work. The TV has little memory; the computer has a disk. */
    static final class Tuning {
        int bulk = 12;          // connections that fill the buffer
        int urgent = 12;        // connections kept ready for skips while the buffer is comfortable
        int cruise = 4;         // connections once far enough ahead: leave bandwidth for everything else
        int maxPiece = 8 * SLAB;
        int firstPiece = 128 * 1024;    // next to the playhead: measured fastest with 12 connections 270 ms away
        double comfortSec = 4;          // below this every connection fills the buffer
        double cruiseSec = 150, burstSec = 75;
        double windowSec = 600;
        int keep = 3;                   // films held at once
        boolean tlsOnly;                // Android: the app promises to use no unencrypted connections
        double behindSec = 30;          // also kept before the playhead, so going back is instant
    }

    // ------------------------------------------------------------------------------------------------ storage

    interface Store extends Closeable {
        int slots();
        void write(int slot, int offset, byte[] data, int from, int length) throws IOException;
        void read(int slot, int offset, byte[] data, int from, int length) throws IOException;
        @Override void close();
    }

    static final class MemoryStore implements Store {
        private final byte[][] slabs;

        MemoryStore(int slots) {
            slabs = new byte[slots][];
        }

        @Override public int slots() { return slabs.length; }

        @Override public void write(int slot, int offset, byte[] data, int from, int length) {
            byte[] slab = slabs[slot];
            if (slab == null) {
                synchronized (slabs) {
                    slab = slabs[slot];
                    if (slab == null) slab = slabs[slot] = new byte[SLAB];
                }
            }
            System.arraycopy(data, from, slab, offset, length);
        }

        @Override public void read(int slot, int offset, byte[] data, int from, int length) {
            System.arraycopy(slabs[slot], offset, data, from, length);
        }

        @Override public void close() {
            java.util.Arrays.fill(slabs, null);
        }
    }

    /** A temporary file. Recent data is served from the system's page cache, so reads run at memory speed. */
    static final class DiskStore implements Store {
        private final File path;
        private final RandomAccessFile file;
        private final FileChannel channel;
        private final int slots;

        DiskStore(File path, int slots) throws IOException {
            this.path = path;
            this.slots = slots;
            this.file = new RandomAccessFile(path, "rw");
            this.channel = file.getChannel();
            path.deleteOnExit();
        }

        @Override public int slots() { return slots; }

        @Override public void write(int slot, int offset, byte[] data, int from, int length) throws IOException {
            ByteBuffer src = ByteBuffer.wrap(data, from, length);
            long at = (long) slot * SLAB + offset;
            while (src.hasRemaining()) at += channel.write(src, at);
        }

        @Override public void read(int slot, int offset, byte[] data, int from, int length) throws IOException {
            ByteBuffer dst = ByteBuffer.wrap(data, from, length);
            long at = (long) slot * SLAB + offset;
            while (dst.hasRemaining()) {
                int n = channel.read(dst, at);
                if (n < 0) throw new IOException("Cache file is shorter than expected");
                at += n;
            }
        }

        @Override public void close() {
            try { file.close(); } catch (IOException ignored) {}
            path.delete();
        }
    }

    private static final class Slab {
        final int slot;
        long bits;
        int pins;

        Slab(int slot) {
            this.slot = slot;
        }
    }

    // ------------------------------------------------------------------------------------------------ servers

    /** One address of the file. All of them hold the same bytes. */
    static final class Mirror {
        final String original;
        final Map<String, String> headers;
        volatile URL resolved;
        int active;
        int cap;
        int failures;
        long goodAtMs = System.currentTimeMillis();
        double connMbps;        // what one connection has been delivering, waiting included
        double bodyRate = 1_000_000;    // bytes a second once a response has started
        volatile long waitNs = 500_000_000L; // usual time from request to first byte
        long shortestWaitNs = 500_000_000L;
        volatile boolean limited; // it refused connections, so none may sit idle
        long restUntilMs;
        long resolvedAtMs;
        boolean dead;
        boolean verified;

        Mirror(String original, Map<String, String> headers, int cap) {
            this.original = original;
            this.headers = headers != null ? new LinkedHashMap<>(headers) : Collections.<String, String>emptyMap();
            this.cap = cap;
        }
    }

    /** One piece being downloaded: [start, end), with pos the next byte to arrive. */
    private static final class Span {
        final long start;
        volatile long end;
        volatile long pos;
        final long startedNs = System.nanoTime();
        volatile long progressNs = startedNs;
        volatile long bodyNs;   // when its first bytes arrived, 0 before that
        volatile Wire wire;
        volatile boolean aborted;
        int races;
        Mirror mirror;

        Span(long start, long end) {
            this.start = start;
            this.pos = start;
            this.end = end;
        }

        void abort() {
            aborted = true;
            Wire w = wire;
            // Saying goodbye over TLS can block, and Android does not allow it on the main thread, where a skip starts.
            if (w != null) CLOSER.execute(w::close);
        }

        /** Bytes a second since the first byte, or 0 while still waiting for it. */
        double rate(long now) {
            long since = bodyNs;
            return since == 0L ? 0.0 : (pos - start) / Math.max(0.05, (now - since) / 1e9);
        }
    }

    /** One player request. */
    final class Reader implements Closeable {
        private long pos;
        private final long start;
        private boolean waiting;
        private long waitingSinceNs, servedNs;
        private double slack;   // seconds of film the player holds beyond what it has shown, estimated
        private boolean open = true;

        private Reader(long pos) {
            this.pos = pos;
            this.start = pos;
        }

        /** The player peeks at the start and the seek table before it settles; do not fill the buffer from there. */
        private boolean settled() {
            return (start >= SLAB && start < fileLength - 8L * SLAB) || pos - start >= 512 * 1024;
        }

        /** Seconds until the player runs dry if nothing more arrives. */
        private double slackAt(long now) {
            return Math.max(0.0, waiting ? slack - (now - waitingSinceNs) / 1e9 : slack);
        }

        long position() {
            return pos;
        }

        int read(byte[] target, int offset, int length) throws IOException {
            if (length <= 0) return 0;
            int slot, inSlab, n;
            Slab slab;
            boolean blocked;
            synchronized (lock) {
                if (pos >= fileLength) return -1;
                long blockedSince = 0L;
                try {
                while (true) {
                    if (closed || !open) throw new IOException("Closed");
                    n = availableLocked(pos, length);
                    if (n > 0) break;
                    if (fatal != null) throw new IOException(fatal);
                    long now = System.nanoTime();
                    if (blockedSince == 0L) {
                        blockedSince = waitingSinceNs = now;
                        waiting = true;
                        waitingReaders++;
                        wakeLocked();
                    } else if (now - Math.max(blockedSince, lastArrivalNs) > 25_000_000_000L) {
                        throw new IOException("Nothing arrived for 25 s");
                    }
                    awaitLocked(200L);
                    if (Thread.currentThread().isInterrupted()) throw new java.io.InterruptedIOException(); // ExoPlayer cancels so
                    dropFrozenLocked(System.nanoTime());
                }
                } finally {
                    if (waiting) {
                        slack = slackAt(System.nanoTime());
                        waitingReaders--;
                    }
                    waiting = false;
                }
                blocked = blockedSince != 0L;
                slab = slabs.get(pos / SLAB);
                slab.pins++;
                slot = slab.slot;
                inSlab = (int) (pos % SLAB);
            }
            try {
                store.read(slot, inSlab, target, offset, n);
            } finally {
                synchronized (lock) {
                    slab.pins--;
                }
            }
            synchronized (lock) {
                pos += n;
                // The player shows film while it reads. A long pause between reads means its own buffer is full.
                long now = System.nanoTime();
                double shown = servedNs == 0L || now - servedNs > 200_000_000L || blocked ? 0.0 : (now - servedNs) / 1e9;
                servedNs = now;
                slack = Math.min(60.0, Math.max(0.0, slack - shown) + n * 0.8 / bytesPerSecond);
            }
            return n;
        }

        @Override public void close() {
            synchronized (lock) {
                open = false;
                readers.remove(this);
                peekers.remove(this);
                lock.notifyAll();
            }
        }
    }

    // ------------------------------------------------------------------------------------------------ state

    private static final AtomicInteger THREADS = new AtomicInteger(1);
    private static final java.util.concurrent.ExecutorService CLOSER = java.util.concurrent.Executors.newCachedThreadPool(r -> {
        Thread t = new Thread(r, "lagoon-turbo-close");
        t.setDaemon(true);
        return t;
    });

    final String key;
    private final Tuning tuning;
    private final Store store;
    private final Object lock = new Object();
    private final Map<Long, Slab> slabs = new HashMap<>();
    private final List<Integer> freeSlots = new ArrayList<>();
    private int nextSlot;
    private final List<Reader> readers = new ArrayList<>();
    private final List<Reader> peekers = new ArrayList<>();
    private final List<Span> spans = new ArrayList<>();
    private final List<Mirror> mirrors = new ArrayList<>();
    private final List<long[]> hints = new ArrayList<>(); // {start, end}, newest first
    private long fileLength = -1L;
    private long resumeAt;          // where reading left off, so the buffer keeps growing between requests
    private long jumpTo = -1L;      // where the player was just told to go; it asks for the data a moment later
    private long jumpUntilNs;
    private long stuckAt;           // the read the player has to finish before it can jump
    private int stuckTries;
    private long startUntilNs;      // until then playback is expected to begin somewhere inside, not at byte 0
    private final java.util.Set<Integer> workers = new java.util.HashSet<>(); // by number; the lowest serve skips
    private int waitingReaders;
    private boolean active;         // the player is on this film
    private boolean cruising;
    private double bytesPerSecond = 1_600_000; // the film's own rate, until its length in time is known
    private double durationSec;
    private volatile boolean closed;
    private volatile String fatal;
    private volatile long lastArrivalNs = System.nanoTime();
    volatile long usedAtMs = System.currentTimeMillis();
    volatile SeekIndex index;
    volatile boolean indexed;       // the search for a seek table is over, found or not

    private long windowBytes, windowStartNs = System.nanoTime();
    private volatile double mbps;
    private double usualRate, aloneRate; // bytes a second of one connection: lately, and at its best
    private static volatile double knownLineRate; // from the film before, so the next one starts with the right size
    private boolean crowded;
    private double lineRate;        // the most that arrives per second in total, in bytes; 0 until measured
    private long totalDownloaded;

    TurboFile(String url, Map<String, String> headers, Store store, Tuning tuning) {
        this.key = url;
        this.store = store;
        this.tuning = tuning;
        mirrors.add(new Mirror(url, headers, capFor(url)));
    }

    /** How many connections servers have accepted, so the next film does not start with refusals. */
    private static final Map<String, Integer> LIMITS = new java.util.concurrent.ConcurrentHashMap<>();

    private static String limitKey(String url) {
        return StreamBackend.safeHost(url);
    }

    private int capFor(String url) {
        Integer learned = LIMITS.get(limitKey(url));
        if (learned != null) return learned;
        // PixelDrain refuses a tenth connection per household, and other devices need some of them.
        return ParallelRangeFetcher.isConnectionCappedHost(url) ? 4 : tuning.bulk + tuning.urgent;
    }

    // ------------------------------------------------------------------------------------------------ opening

    /**
     * Fetches the first bytes and learns the size. Throws when the server does not support ranges, in which case the
     * caller falls back to a plain stream.
     */
    void open() throws IOException {
        Mirror m = mirrors.get(0);
        IOException last = null;
        synchronized (lock) {
            workers.add(1);
        }
        for (int i = 2; i <= Math.min(tuning.urgent, m.cap); i++) {
            final int number = i;
            synchronized (lock) {
                workers.add(number);
            }
            spawn(() -> greet(m, number));
        }
        for (int attempt = 0; attempt < 3 && !closed; attempt++) {
            Wire wire = null;
            Span span = new Span(0L, 256 * 1024);
            try {
                wire = request(m, null, 0L, span.end - 1L, attempt);
                if (wire.status == 429 || wire.status == 503 || ParallelRangeFetcher.isConnectionRefusal(wire.status, m.original)) {
                    last = new IOException("HTTP " + wire.status);
                    wire.close();
                    synchronized (lock) {
                        m.limited = true;
                        m.cap = Math.min(m.cap, 4);
                        lock.notifyAll();
                    }
                    pause(500L * (attempt + 1));
                    continue;
                }
                long total = wire.total();
                if (wire.status != 206 || total <= 0L) {
                    int status = wire.status;
                    wire.close();
                    throw new IOException(status == 200 ? "Server ignores ranges" : "HTTP " + status);
                }
                synchronized (lock) {
                    fileLength = total;
                    lock.notifyAll();
                    m.verified = true;
                    m.active++;
                    span.end = Math.min(span.end, total);
                    span.mirror = m;
                    span.wire = wire;
                    spans.add(span);
                }
                final Wire opened = wire;
                spawn(() -> firstWorker(m, opened, span));
                return;
            } catch (IOException e) {
                if (wire != null) wire.close();
                last = e;
                String msg = String.valueOf(e.getMessage());
                if (msg.startsWith("HTTP 4") || msg.startsWith("Server ignores")) break;
            }
        }
        throw last != null ? last : new IOException("Closed");
    }

    /** Connects before the size is even known, so the first pieces start one round trip earlier. */
    private void greet(Mirror m, int number) {
        Wire wire = null;
        try {
            wire = Wire.connect(new URL(m.original), READ_TIMEOUT_MS, number);
        } catch (IOException ignored) {}
        synchronized (lock) {
            long deadline = System.currentTimeMillis() + 15_000L;
            while (fileLength <= 0 && !closed && !m.limited && System.currentTimeMillis() < deadline) awaitLocked(250L);
            if (m.limited && wire != null) {
                wire.close();
                wire = null;
            }
            while (fileLength <= 0 && !closed && System.currentTimeMillis() < deadline) awaitLocked(250L);
            if (closed || fileLength <= 0) {
                if (wire != null) wire.close();
                workers.remove(number);
                return;
            }
        }
        if (wire != null && !wire.serves(m.resolved)) { // the address redirected to another server
            wire.close();
            wire = null;
        }
        work(number, wire, wire == null ? null : m);
    }

    long length() {
        synchronized (lock) {
            return fileLength;
        }
    }

    boolean isClosed() {
        return closed;
    }

    /** A second address that should hold the same file. It is used only after its size and a sample match. */
    void addMirror(String url, Map<String, String> headers) {
        synchronized (lock) {
            if (closed || mirrors.size() >= 4) return;
            for (Mirror m : mirrors) {
                if (m.original.equals(url) || (m.resolved != null && m.resolved.toString().equals(url))) return;
            }
        }
        spawn(() -> verifyMirror(new Mirror(url, headers, capFor(url))));
    }

    private void verifyMirror(Mirror candidate) {
        Wire wire = null;
        try {
            long length = length();
            // Compare a stretch from the middle: same-sized files with different contents exist.
            long at = length / 2 / SUB * SUB;
            int size = (int) Math.min(64 * 1024, length - at);
            byte[] ours = new byte[size], theirs = new byte[size];
            wire = request(candidate, null, at, at + size - 1L, 0);
            if (wire.status != 206 || wire.total() != length) return;
            for (int got = 0; got < size;) got += wire.read(theirs, got, size - got);
            candidate.connMbps = 0.0;
            hintRange(at, size);
            try (Reader r = reader(at, false)) {
                for (int got = 0; got < size;) {
                    int n = r.read(ours, got, size - got);
                    if (n < 0) return;
                    got += n;
                }
            }
            if (!java.util.Arrays.equals(ours, theirs)) return;
            synchronized (lock) {
                if (closed) return;
                candidate.verified = true;
                mirrors.add(candidate);
                wakeLocked();
            }
            log("Second server for this film: " + StreamBackend.safeHost(candidate.resolved.toString()));
        } catch (IOException ignored) {
        } finally {
            if (wire != null) wire.close();
        }
    }

    // ------------------------------------------------------------------------------------------------ reading

    Reader reader(long pos) {
        return reader(pos, true);
    }

    /** For reading headers and seek tables: does not move the playhead. */
    Reader peek(long pos) {
        return reader(pos, false);
    }

    private Reader reader(long pos, boolean playback) {
        Reader r = new Reader(Math.max(0L, pos));
        synchronized (lock) {
            usedAtMs = System.currentTimeMillis();
            if (playback) readers.add(0, r); // the newest request is where the player is now
            else peekers.add(r);
            if (playback) {
                active = true;
                resumeAt = r.pos;
                jumpTo = -1L;
                cruising = false;
                if (r.settled()) startUntilNs = 0L;
                dropUselessLocked();
            }
            wakeLocked();
        }
        return r;
    }

    /** Bytes ready at pos without waiting, up to max and the end of that slab. */
    private int availableLocked(long pos, int max) {
        Slab slab = slabs.get(pos / SLAB);
        if (slab == null) return 0;
        int inSlab = (int) (pos % SLAB);
        int sub = inSlab / SUB;
        if ((slab.bits >>> sub & 1L) == 0L) return 0;
        int run = Long.numberOfTrailingZeros(~(slab.bits >>> sub));
        long end = Math.min((long) SLAB, (long) (sub + run) * SUB);
        end = Math.min(end, fileLength - pos / SLAB * SLAB);
        return (int) Math.min(max, end - inSlab);
    }

    private boolean haveLocked(long pos) {
        Slab slab = slabs.get(pos / SLAB);
        return slab != null && (slab.bits >>> (int) (pos % SLAB / SUB) & 1L) != 0L;
    }

    /** First byte at or after pos that is not stored, up to limit. */
    private long storedUntilLocked(long pos, long limit) {
        long p = pos;
        while (p < limit) {
            Slab slab = slabs.get(p / SLAB);
            int sub = (int) (p % SLAB / SUB);
            if (slab == null || (slab.bits >>> sub & 1L) == 0L) return p;
            int run = Math.min(SUBS - sub, Long.numberOfTrailingZeros(~(slab.bits >>> sub)));
            p = p / SUB * SUB + (long) run * SUB;
        }
        return limit;
    }

    /** Whether playback could begin at this moment without waiting. */
    boolean ready(double seconds) {
        SeekIndex idx = index;
        return idx != null && has(idx.offsetFor(seconds), (long) (bytesPerSecond * 5));
    }

    boolean has(long from, long length) {
        synchronized (lock) {
            long end = Math.min(fileLength, from + length);
            return storedUntilLocked(from, end) >= end;
        }
    }

    /** Seconds of film ready after the playhead. */
    double aheadSeconds() {
        synchronized (lock) {
            long at = playheadLocked();
            return slackLocked(System.nanoTime())
                + (storedUntilLocked(at, Math.min(fileLength, at + windowLocked())) - at) / bytesPerSecond;
        }
    }

    double throughputMbps() {
        return System.nanoTime() - lastArrivalNs > 3_000_000_000L ? 0.0 : mbps;
    }

    /** Whether data is still coming in; a slow moment is not a dead server. */
    boolean isArriving() {
        return System.nanoTime() - lastArrivalNs < 4_000_000_000L;
    }

    long lastBytesMs() {
        return System.currentTimeMillis() - (System.nanoTime() - lastArrivalNs) / 1_000_000L;
    }

    int activeConnections() {
        synchronized (lock) {
            return spans.size();
        }
    }

    long downloadedBytes() {
        synchronized (lock) {
            return totalDownloaded;
        }
    }

    /** The player left this film: stop downloading, keep what is here. */
    void park() {
        synchronized (lock) {
            active = false;
            jumpTo = -1L;
            hints.clear();
            for (Span s : spans) s.abort();
        }
    }

    // ------------------------------------------------------------------------------------------------ hints

    void setDuration(double seconds) {
        if (seconds < 30) return;
        synchronized (lock) {
            if (Math.abs(durationSec - seconds) < 1) return;
            durationSec = seconds;
            if (fileLength > 0) bytesPerSecond = Math.max(50_000, fileLength / seconds);
        }
    }

    /** The viewer is probably about to jump here (hovering or dragging on the timeline): have it ready. */
    void hintTime(double seconds) {
        SeekIndex idx = index;
        long at;
        if (idx != null) at = idx.offsetFor(seconds);
        else if (durationSec > 0) at = (long) (length() * Math.min(1.0, seconds / durationSec));
        else return;
        hintRange(at, (long) Math.max(2L * SLAB, bytesPerSecond * 2.5));
    }

    /** Playback will resume at a later moment, so do not fill the buffer from the start of the file. */
    void expectResume() {
        synchronized (lock) {
            if (readers.isEmpty() || !readers.get(0).settled()) startUntilNs = System.nanoTime() + 8_000_000_000L;
        }
    }

    /** The player was told to jump here. Its own request follows up to 400 ms later, so start without it. */
    void jumpTime(double seconds) {
        SeekIndex idx = index;
        if (idx == null) return;
        long at = idx.offsetFor(seconds);
        synchronized (lock) {
            if (closed || !active || fileLength <= 0 || at < 0 || at >= fileLength) return;
            // The player cannot leave before the read it is in returns (cutting that off hangs mpv 0.42), so bring those
            // few bytes on two connections at once, whatever is already on its way.
            for (Reader r : readers) {
                if (!r.waiting) continue;
                stuckAt = r.pos;
                stuckTries = 2;
            }
            jumpTo = at / SUB * SUB;
            jumpUntilNs = System.nanoTime() + 2_000_000_000L;
            cruising = false;
            dropUselessLocked();
            wakeLocked();
        }
    }

    void hintRange(long at, long size) {
        synchronized (lock) {
            if (closed || fileLength <= 0) return;
            long start = Math.max(0L, Math.min(at, fileLength - 1)) / SUB * SUB;
            long end = Math.min(fileLength, (start + size + SUB - 1) / SUB * SUB);
            if (storedUntilLocked(start, end) >= end) return;
            for (int i = hints.size() - 1; i >= 0; i--) if (hints.get(i)[0] == start) hints.remove(i);
            hints.add(0, new long[] { start, end });
            while (hints.size() > 3) {
                int done = hints.size() - 1;
                while (done > 0 && storedUntilLocked(hints.get(done)[0], hints.get(done)[1]) < hints.get(done)[1]) done--;
                long[] stale = hints.remove(done > 0 ? done : hints.size() - 1); // the oldest that is complete, or the oldest
                for (Span s : spans) {
                    if (s.start >= stale[0] && s.end <= stale[1] && !wantedLocked(s.pos)) s.abort();
                }
            }
            wakeLocked();
        }
    }

    // ------------------------------------------------------------------------------------------------ scheduling

    private boolean jumpingLocked() {
        if (jumpTo >= 0 && System.nanoTime() > jumpUntilNs) jumpTo = -1L; // it had the place in its own memory
        return jumpTo >= 0;
    }

    private long playheadLocked() {
        return jumpingLocked() ? jumpTo : readers.isEmpty() ? resumeAt : readers.get(0).pos;
    }

    private double slackLocked(long now) {
        return jumpingLocked() || readers.isEmpty() ? 0.0 : readers.get(0).slackAt(now);
    }

    private long windowLocked() {
        long byTime = (long) (bytesPerSecond * tuning.windowSec);
        return Math.max(8L * SLAB, Math.min(byTime, (long) store.slots() * SLAB * 6 / 10));
    }

    private boolean wantedLocked(long pos) {
        long head = playheadLocked();
        if (active && pos >= head - SLAB && pos < head + windowLocked()) return true;
        for (Reader r : readers) if (pos >= r.pos - SLAB && pos < r.pos + 2L * SLAB) return true;
        for (Reader r : peekers) if (pos >= r.pos - SLAB && pos < r.pos + SLAB) return true;
        for (long[] h : hints) if (pos >= h[0] && pos < h[1]) return true;
        return false;
    }

    /**
     * How many bytes may be on their way at once. On a slow line more connections do not bring more, they only make
     * the piece that is needed now share the line with pieces that are not.
     */
    private long allowedLocked() {
        if (lineRate <= 0) return knownLineRate > 0 ? (long) Math.max(384 * 1024, Math.min(3L * SLAB, knownLineRate * 0.6)) : 2L * SLAB;
        if (!crowdedLocked()) {
            return (long) Math.max(3L * SLAB, lineRate * (0.5 + 4 * bestLocked().shortestWaitNs / 1e9));
        }
        return (long) Math.max(384 * 1024, lineRate * (0.15 + 2 * bestLocked().shortestWaitNs / 1e9));
    }

    /**
     * Whether the line is the limit. Then every connection is slower than one was by itself. When the server limits each
     * connection instead, they all stay equally fast and more of them bring more. A full line also shows in answers that
     * take much longer than they can: they queue behind our own downloads.
     */
    private boolean crowdedLocked() {
        if (lineRate <= 0) return false;
        Mirror m = bestLocked();
        double share = crowded ? 0.85 : 0.6; // not back and forth
        crowded = (usualRate > 0 && usualRate < aloneRate * share)
            || m.waitNs > m.shortestWaitNs * (crowded ? 1.5 : 2.0) + (crowded ? 20_000_000L : 60_000_000L);
        return crowded;
    }

    private long onTheirWayLocked() {
        long bytes = 0;
        for (Span s : spans) if (!s.aborted) bytes += s.end - s.pos;
        return bytes;
    }

    /** What one more connection would get: what the server gives each, or its share of the line. */
    private double fairRateLocked(Mirror m) {
        return !crowdedLocked() ? m.bodyRate : Math.max(20_000, Math.min(m.bodyRate, lineRate / Math.max(1, spans.size())));
    }

    /** After a skip, stop downloads outside the new window, except those done sooner than a new connection is made. */
    private void dropUselessLocked() {
        long now = System.nanoTime(), head = playheadLocked() / SUB * SUB;
        // What a new connection costs depends on the distance: three trips. Next door it is cheap, so cut sooner there.
        double trip = bestLocked().shortestWaitNs / 1e9;
        double finish = crowdedLocked() ? lineRate * Math.min(0.25, trip * 1.5) : Double.MAX_VALUE; // together they may delay the new place by this much
        for (Span s : spans) {
            // A piece that has yet to come through what lies before the new place: leave it that part only.
            if (!s.aborted && s.pos + 64 * 1024 < head && s.end > head) s.end = head;
            if (s.aborted || wantedLocked(s.pos)) continue;
            double rate = Math.max(s.rate(now), s.mirror == null ? 1e6 : s.mirror.bodyRate * 0.5);
            long left = s.end - s.pos;
            if (left / rate > Math.min(1.2, Math.max(0.15, trip * 4)) || left > finish || now - s.progressNs > 1_000_000_000L) s.abort();
            else finish -= left;
        }
    }

    private void wakeLocked() {
        if (closed) return;
        // A film that is only being prepared gets the few skip connections; playing it brings the rest.
        int target = active ? targetWorkersLocked() : Math.min(tuning.urgent, targetWorkersLocked());
        for (int n = 1; n <= target; n++) {
            final int number = n;
            if (workers.add(number)) spawn(() -> work(number, null, null));
        }
        lock.notifyAll();
    }

    private int targetWorkersLocked() {
        int room = 0;
        for (Mirror m : mirrors) if (!m.dead) room += m.cap;
        return Math.min(room, tuning.bulk + tuning.urgent);
    }

    private int reservedLocked() {
        int all = targetWorkersLocked();
        return all >= 12 ? Math.min(tuning.urgent, all / 2) : all >= 4 ? 1 : 0;
    }

    private Mirror bestLocked() {
        Mirror best = mirrors.get(0);
        for (Mirror m : mirrors) if (!m.dead && (best.dead || m.connMbps > best.connMbps)) best = m;
        return best;
    }

    /**
     * How much to ask for at once, {@code due} seconds before it is needed. Small next to the playhead, where the first
     * picture waits for it. Further on, as large as fits in half the time left, and never so small that a connection
     * spends most of its time waiting for the next response.
     */
    private int pieceSize(long distance, double slack) {
        if (distance < 16L * tuning.firstPiece && slack < 2.0) return tuning.firstPiece;
        Mirror m = bestLocked();
        double wait = m.waitNs / 1e9, due = slack + distance / bytesPerSecond;
        double size = Math.max(m.bodyRate * (due * 0.5 - wait), Math.max(256 * 1024, m.bodyRate * wait));
        // A skip cannot cancel a piece without losing the connection, so none takes much longer than two seconds.
        size = Math.min(size, Math.max(SLAB, m.bodyRate * 2.0));
        return (int) Math.min(size, tuning.maxPiece) / (128 * 1024) * (128 * 1024);
    }

    /** First stretch in [from, limit) that is neither stored nor on its way, at most one piece long. */
    private Span gapLocked(long from, long until, long origin, double slack, int warm) {
        // Pieces end on a sub-block, or at the end of the file: a half-filled sub-block must never count as stored.
        long limit = Math.min(fileLength, (until + SUB - 1) / SUB * SUB);
        long p = from / SUB * SUB;
        while (p < limit) {
            p = storedUntilLocked(p, limit);
            if (p >= limit) return null;
            long covered = p;
            for (Span s : spans) if (!s.aborted && s.pos / SUB * SUB <= p && s.end > covered) covered = s.end;
            if (covered > p) {
                p = covered;
                continue;
            }
            long end = Math.min(limit, p + Math.max(warm, pieceSize(Math.max(0L, p - origin), slack)));
            for (Span s : spans) if (!s.aborted && s.start > p && s.start < end) end = s.start;
            for (long q = p + SUB; q < end; q += SUB) {
                if (haveLocked(q)) {
                    end = q;
                    break;
                }
            }
            return new Span(p, end);
        }
        return null;
    }

    /** Seconds until this piece is complete, judged by how it has been going. */
    private double etaLocked(Span s, long now) {
        Mirror m = s.mirror != null ? s.mirror : mirrors.get(0);
        double left = s.end - s.pos, wait = m.waitNs / 1e9, fair = fairRateLocked(m), elapsed = (now - s.startedNs) / 1e9;
        double rate = s.rate(now), silent = (now - s.progressNs) / 1e9;
        if (rate <= 0) {
            // Nothing yet. The longer past the usual wait, the longer it will probably still take.
            double more = elapsed < Math.max(0.25, wait * 1.3) ? Math.max(0.0, wait - elapsed) : elapsed;
            return more + left / fair;
        }
        // Response bodies speed up as they go, so do not judge the first moments harshly.
        if (elapsed < wait + 0.4) rate = Math.max(rate, fair * 0.5);
        return left / rate + (silent > 0.5 ? silent * 1.5 : 0.0);
    }

    /**
     * The piece that will miss its moment by the most, to be shared or fetched a second time. One connection in ten is
     * many times slower than the others; without this it decides when playback goes on.
     */
    private Span lateLocked(long head, double slack, long until, long now, double gapDue) {
        Span worst = null;
        double worstBy = 0.1, worstEta = 0;
        for (Span s : spans) {
            if (s.aborted || s.races >= 2 || s.end <= head || s.start >= until) continue;
            Mirror m = s.mirror != null ? s.mirror : mirrors.get(0);
            double due = slack + Math.max(0L, s.pos - head) / bytesPerSecond;
            if (due > gapDue) continue; // something not even asked for is needed sooner
            double eta = etaLocked(s, now), endDue = slack + (s.end - head) / bytesPerSecond;
            double again = m.waitNs / 1e9 + Math.min(s.end - s.pos, 256 * 1024) / fairRateLocked(m);
            double by = eta - (s.end - s.pos > 1024 * 1024 ? endDue * 0.8 : due);
            if (by > worstBy && eta > again * 1.4 + 0.1) {
                worstBy = by;
                worst = s;
                worstEta = eta;
            }
        }
        if (worst == null) return null;
        Mirror m = worst.mirror != null ? worst.mirror : mirrors.get(0);
        double left = worst.end - worst.pos, rate = worst.rate(now), fair = fairRateLocked(m);
        if (rate > 0 && left >= 512 * 1024 && now - worst.progressNs < 500_000_000L) {
            // It moves, only slowly: leave it what it can deliver by the time the other part would be here.
            rate = left / worstEta;
            double keep = rate * (m.waitNs / 1e9 + left / fair) / (1.0 + rate / fair);
            long middle = (long) (worst.pos + keep) / SUB * SUB;
            if (middle >= worst.pos + 64 * 1024 && middle < worst.end) {
                long end = Math.min(worst.end, middle + pieceSize(Math.max(0L, middle - head), slack));
                worst.end = middle;
                return new Span(middle, end);
            }
        }
        worst.races++;
        long from = Math.max(worst.pos, Math.min(worst.end - 1, head)) / SUB * SUB;
        Span race = new Span(from, Math.min(worst.end, from + 256 * 1024));
        worst.end = race.end; // the rest goes to whoever is free, not to a connection that is late already
        return race;
    }

    /** Requests other than the playhead's: the seek table, or the one the player is about to drop. */
    private Span blockedLocked(List<Reader> blocked, long now, int warm) {
        for (Reader r : blocked) {
            if (!r.waiting) continue;
            Span gap = gapLocked(r.pos, Math.min(fileLength, r.pos + SLAB / 2), r.pos, 0.0, warm);
            if (gap != null) return gap;
            Span late = lateLocked(r.pos, 0.0, r.pos + 256 * 1024, now, Double.MAX_VALUE);
            if (late != null) return late;
        }
        return null;
    }

    private Span hintedLocked(int warm) {
        for (int i = 0; i < hints.size(); i++) {
            long[] h = hints.get(i);
            Span hinted = gapLocked(h[0], h[1], h[0], 0.0, warm);
            if (hinted != null) return hinted;
        }
        return null;
    }

    /** Also called by a waiting reader: when every connection hangs at once, no worker is left to notice. */
    private void dropFrozenLocked(long now) {
        long limit = waitingReaders > 0 ? 1_500_000_000L : 3_000_000_000L;
        for (Span s : spans) {
            long silent = now - s.progressNs;
            if (!s.aborted && silent > limit && silent > (s.mirror == null ? 0L : s.mirror.waitNs * 4)) s.abort();
        }
    }

    /** The next piece for this connection, or null when there is nothing useful to do. */
    private Span nextLocked(boolean reserved, int warm) {
        if (fileLength <= 0) return null;
        long now = System.nanoTime();
        dropFrozenLocked(now);
        long head = playheadLocked();
        double slack = slackLocked(now);
        long limit = Math.min(fileLength, head + windowLocked());
        boolean jumping = jumpTo >= 0;
        boolean resuming = !jumping && startUntilNs != 0L && now < startUntilNs;
        boolean settled = !resuming && (jumping || readers.isEmpty() || readers.get(0).settled());
        double ahead = slack + (storedUntilLocked(head, limit) - head) / bytesPerSecond;

        if (stuckTries > 0) {
            stuckTries--;
            long from = storedUntilLocked(stuckAt / SUB * SUB, Math.min(fileLength, stuckAt + 512 * 1024)) / SUB * SUB;
            if (jumping && from < fileLength && !haveLocked(from)) return new Span(from, Math.min(fileLength, from + 256 * 1024));
        }
        Span needed = blockedLocked(peekers, now, warm);
        // While it jumps the player first finishes the read it is in, so that one matters as much as the new place.
        if (needed == null && readers.size() > (jumping ? 0 : 1)) {
            needed = blockedLocked(jumping ? readers : readers.subList(1, readers.size()), now, 0);
        }
        if (needed != null) return needed;
        long room = allowedLocked() - onTheirWayLocked();
        if (room <= 0) return null;
        Span chosen = chooseLocked(reserved, warm, now, head, slack, limit, ahead, resuming, settled);
        if (chosen != null) chosen.end = Math.min(chosen.end, chosen.start + Math.max(tuning.firstPiece, room / SUB * SUB));
        return chosen;
    }

    private Span chooseLocked(boolean reserved, int warm, long now, long head, double slack, long limit, double ahead,
                              boolean resuming, boolean settled) {
        Span needed;
        // 1. Where the viewer is pointing, when playback itself has a few seconds.
        if ((resuming || ahead > (reserved ? 1.5 : 6.0)) && (needed = hintedLocked(warm)) != null) return needed;
        // 2. The next few seconds, and whatever is late.
        if (active) {
            long near = Math.min(limit, head + (settled ? (long) Math.max(4L * SLAB, bytesPerSecond * 4) : resuming ? SLAB / 2 : SLAB));
            Span gap = gapLocked(head, near, head, slack, warm);
            double gapDue = gap == null ? Double.MAX_VALUE : slack + (gap.start - head) / bytesPerSecond;
            Span late = lateLocked(head, slack, Math.min(limit, head + (long) (bytesPerSecond * 20)), now, gapDue);
            if (late != null) return late;
            if (gap != null) return gap;
        }
        if ((needed = hintedLocked(warm)) != null) return needed;
        if (!active || !settled) return null;
        // 3. Fill the buffer; ease off once it is long, and start again before it is short.
        if (ahead > tuning.cruiseSec) cruising = true;
        else if (ahead < tuning.burstSec) cruising = false;
        // Ready connections make a skip fast; use them only when the others do not keep up.
        if (reserved && ahead > tuning.comfortSec && (ahead > 20 || mbps * 125_000 > bytesPerSecond * 1.7)) return null;
        if (cruising && spans.size() >= Math.min(tuning.cruise, Math.max(1, targetWorkersLocked() / 2))) return null;
        Span next = null;
        long behind = (long) (bytesPerSecond * (ahead > 25 ? tuning.behindSec : tuning.behindSec / 2));
        if (ahead > 8 && behind * 4 + limit - head < (long) store.slots() * SLAB) {
            next = gapLocked(Math.max(0L, head - behind), head, head - behind, 25, 0);
        }
        if (next == null) next = gapLocked(head, limit, head, slack, warm);
        if (next != null && reserved) {
            // Short work only: a skip may need this connection any moment.
            long most = (long) Math.max(256 * 1024, Math.min(SLAB, bestLocked().bodyRate * 0.8)) / SUB * SUB;
            next.end = Math.min(next.end, next.start + most);
        }
        return next;
    }

    private Mirror pickMirrorLocked(Mirror current) {
        long now = System.currentTimeMillis();
        Mirror best = null;
        double bestScore = -1;
        for (Mirror m : mirrors) {
            if (m.dead || now < m.restUntilMs || m.active >= m.cap) continue;
            // Untried servers get two connections to prove themselves; after that speed per connection decides.
            // A server gives each connection less the more there are. Changing costs a handshake, so not for a little.
            double score = m.connMbps <= 0 ? (m.active < 2 ? 1000 : 0.1) : m.connMbps / (1.0 + m.active / 6.0) * (m == current ? 1.8 : 1.0);
            if (score > bestScore) {
                bestScore = score;
                best = m;
            }
        }
        return best;
    }

    // ------------------------------------------------------------------------------------------------ workers

    private static void spawn(Runnable task) {
        Thread t = new Thread(task, "lagoon-turbo-" + THREADS.getAndIncrement());
        t.setDaemon(true);
        t.start();
    }

    private void firstWorker(Mirror m, Wire wire, Span span) {
        boolean usable = receive(m, wire, span);
        work(1, usable ? wire : null, usable ? m : null);
    }

    private void work(int number, Wire wire, Mirror mirror) {
        int idleConnects = 0; // connections made without having had anything to fetch
        long usedNs = System.nanoTime();
        try {
            while (!closed) {
                if (wire != null && wire.stale()) {
                    wire.close();
                    wire = null;
                }
                Span span = null;
                Mirror target;
                synchronized (lock) {
                    if (allDeadLocked()) {
                        fatal = "Every server refused this file";
                        lock.notifyAll();
                        return;
                    }
                    boolean idle = !active && hints.isEmpty() && System.nanoTime() - usedNs > 30_000_000_000L;
                    if (idle) return; // parked: a new request starts workers again
                    if (number > targetWorkersLocked()) return; // the server allows fewer than there are
                    target = pickMirrorLocked(wire == null ? null : mirror);
                    // Connect first and choose after: otherwise the piece that is needed most waits for a handshake
                    // while connections that are ready fetch what comes later.
                    boolean connect = wire == null && target != null && target.resolved != null && idleConnects < 3;
                    if (!connect) {
                        if (target != null) span = nextLocked(number <= reservedLocked(), wire == null ? 0 : wire.warmBytes());
                        if (span == null) {
                            awaitLocked(waitingReaders > 0 ? 60L : 250L);
                            continue;
                        }
                        target.active++;
                        span.mirror = target;
                        spans.add(span);
                    }
                }
                if (span == null) {
                    idleConnects++;
                    mirror = target;
                    try {
                        wire = Wire.connect(target.resolved, READ_TIMEOUT_MS, number);
                    } catch (IOException e) {
                        synchronized (lock) {
                            target.failures++;
                            target.restUntilMs = System.currentTimeMillis() + Math.min(2000L, 150L * target.failures);
                        }
                    }
                    continue;
                }
                if (wire != null && (wire.isClosed() || target != mirror)) {
                    wire.close();
                    wire = null;
                }
                mirror = target;
                wire = fetch(mirror, wire, span, number);
                idleConnects = 0;
                usedNs = System.nanoTime();
            }
        } finally {
            if (wire != null) wire.close();
            synchronized (lock) {
                workers.remove(number);
            }
        }
    }

    private boolean allDeadLocked() {
        for (Mirror m : mirrors) if (!m.dead) return false;
        return true;
    }

    /** Downloads one piece and returns the connection if it can be used again. */
    private Wire fetch(Mirror mirror, Wire wire, Span span, int number) {
        Wire used = wire;
        try {
            long asked = System.nanoTime();
            used = request(mirror, wire, span.pos, span.end - 1L, number, span);
            if (used == wire) {
                // The usual wait. A few frozen answers must not teach it that seconds are normal.
                long took = Math.min(System.nanoTime() - asked, mirror.waitNs * 3 / 2 + 50_000_000L);
                mirror.waitNs = (mirror.waitNs * 7 + took) / 8;
                mirror.shortestWaitNs = Math.min(mirror.shortestWaitNs + 20_000L, took);
            }
            if (span.aborted) throw new IOException("Cancelled");
            if (used.status != 206 || used.rangeStart() != span.pos || (used.total() > 0 && used.total() != length())) {
                refused(mirror, used);
                used.close();
                finish(mirror, span);
                return null;
            }
        } catch (IOException e) {
            if (used != null) used.close();
            if (!span.aborted) failed(mirror);
            finish(mirror, span);
            return null;
        }
        return receive(mirror, used, span) ? used : null;
    }

    private void refused(Mirror mirror, Wire wire) {
        synchronized (lock) {
            long now = System.currentTimeMillis();
            boolean busy = wire.status == 429 || wire.status == 503
                || (wire.status == 403 && ParallelRangeFetcher.isConnectionCappedHost(mirror.original));
            if (busy) {
                // The server asks for less. Give it less, and a moment.
                int accepted = 0;
                for (Span s : spans) if (s.mirror == mirror && s.bodyNs != 0L && !s.aborted) accepted++;
                mirror.cap = Math.min(mirror.cap, Math.max(2, accepted));
                mirror.limited = true;
                LIMITS.put(limitKey(mirror.original), mirror.cap);
                if (accepted == 0) mirror.restUntilMs = now + 400L;
            } else {
                // A signed link that expired: resolve it again from the original address, once in a while.
                if (now - mirror.resolvedAtMs > 5000L) mirror.resolved = null;
                mirror.restUntilMs = now + 400L;
                if (++mirror.failures >= 6 && now - mirror.goodAtMs > 6000L) mirror.dead = true;
            }
        }
    }

    private void failed(Mirror mirror) {
        synchronized (lock) {
            long now = System.currentTimeMillis();
            mirror.failures++;
            if (mirror.failures >= 4) mirror.restUntilMs = now + Math.min(2000L, 100L * mirror.failures);
            if (mirror.failures >= 40 && now - mirror.goodAtMs > 20_000L) mirror.dead = true;
        }
    }

    private void finish(Mirror mirror, Span span) {
        synchronized (lock) {
            mirror.active--;
            spans.remove(span);
            if (waitingReaders > 0) lock.notifyAll();
        }
    }

    /** Stores the body of an accepted response. True when the connection is ready for another request. */
    private boolean receive(Mirror mirror, Wire wire, Span span) {
        byte[] data = new byte[64 * 1024];
        int held = 0; // bytes of data not yet stored
        boolean clean = false;
        try {
            while (!closed && !span.aborted) {
                long at = span.pos + held;
                long end = span.end; // another worker may take over the second half at any time
                if (at >= end) {
                    clean = true;
                    break;
                }
                int n = wire.read(data, held, (int) Math.min(data.length - held, end - at));
                if (n < 0) break;
                held += n;
                span.progressNs = lastArrivalNs = System.nanoTime();
                if (span.bodyNs == 0L) span.bodyNs = span.progressNs;
                boolean last = span.pos + held >= end;
                // Keep whole sub-blocks only; the tail waits for the bytes that complete it.
                int whole = last ? held : held / SUB * SUB;
                if (whole == 0) continue;
                if (!put(span.pos, data, whole)) break;
                span.pos += whole;
                held -= whole;
                if (held > 0) System.arraycopy(data, whole, data, 0, held);
                count(whole);
                if (redundant(span)) break; // a racing connection already brought the rest
            }
        } catch (IOException e) {
            if (!span.aborted && !closed) failed(mirror);
        } finally {
            long now = System.nanoTime();
            long got = span.pos - span.start;
            synchronized (lock) {
                if (got >= 64 * 1024) {
                    double rate = got * 8 / 1e6 / Math.max(0.01, (now - span.startedNs) / 1e9);
                    mirror.connMbps = mirror.connMbps <= 0 ? rate : mirror.connMbps * 0.8 + rate * 0.2;
                    long body = span.bodyNs == 0L ? 0L : now - span.bodyNs;
                    if (got >= 128 * 1024 && body > Math.max(50_000_000L, mirror.waitNs)) { // shorter ones came in one burst
                        double one = got * 1e9 / body;
                        usualRate = usualRate <= 0 ? one : usualRate * 0.85 + one * 0.15;
                        aloneRate = Math.max(crowded ? aloneRate : aloneRate * 0.998, one); // a full line hides it
                    }
                    if (got >= 256 * 1024) mirror.bodyRate = Math.max(50_000, mirror.bodyRate * 0.85 + span.rate(now) * 0.15);
                    mirror.failures = 0;
                    mirror.goodAtMs = System.currentTimeMillis();
                }
                if (clean) {
                    // Whoever is still fetching what this piece just delivered can stop.
                    for (Span s : spans) if (s != span && !s.aborted && storedUntilLocked(s.pos / SUB * SUB, s.end) >= s.end) s.abort();
                }
            }
            wire.delivered(span.pos - span.start, span.bodyNs == 0L ? 0L : now - span.bodyNs, mirror.waitNs);
            if (clean) wire.finish();
            else wire.close();
            finish(mirror, span);
        }
        return !wire.isClosed();
    }

    private boolean redundant(Span span) {
        synchronized (lock) {
            return span.pos < span.end && storedUntilLocked(span.pos, span.end) >= span.end;
        }
    }

    private void count(int bytes) {
        synchronized (lock) {
            totalDownloaded += bytes;
            windowBytes += bytes;
            long now = System.nanoTime();
            long dt = now - windowStartNs;
            if (dt >= 500_000_000L) {
                double sample = windowBytes * 8 / (dt / 1000.0);
                // Forget slowly, and only while enough was asked for to judge the line.
                if (dt < 1_500_000_000L) lineRate = Math.max(sample * 125_000, spans.size() >= 4 && !cruising ? lineRate * 0.97 : lineRate);
                if (dt < 1_500_000_000L && spans.size() >= 2) knownLineRate = lineRate;
                mbps = dt > 3_000_000_000L || mbps <= 0 ? sample : mbps * 0.5 + sample * 0.5;
                windowStartNs = now;
                windowBytes = 0L;
            }
        }
    }

    /** Stores bytes at a sub-block boundary. False when there is no room that matters less. */
    private boolean put(long at, byte[] data, int length) throws IOException {
        int done = 0;
        while (done < length) {
            long pos = at + done;
            int inSlab = (int) (pos % SLAB);
            int n = Math.min(length - done, SLAB - inSlab);
            Slab slab;
            synchronized (lock) {
                if (closed) return false;
                slab = slabs.get(pos / SLAB);
                if (slab == null) {
                    int slot = takeSlotLocked(pos / SLAB);
                    if (slot < 0) return false;
                    slab = new Slab(slot);
                    slabs.put(pos / SLAB, slab);
                }
                slab.pins++;
            }
            boolean stored = false;
            try {
                store.write(slab.slot, inSlab, data, done, n);
                stored = true;
            } finally {
                synchronized (lock) {
                    slab.pins--;
                    if (stored) {
                        int first = inSlab / SUB, count = (n + SUB - 1) / SUB;
                        slab.bits |= (count >= 64 ? -1L : (1L << count) - 1L) << first;
                    }
                    if (waitingReaders > 0) lock.notifyAll();
                }
            }
            done += n;
        }
        return true;
    }

    private int takeSlotLocked(long forSlab) {
        if (!freeSlots.isEmpty()) return freeSlots.remove(freeSlots.size() - 1);
        if (nextSlot < store.slots()) return nextSlot++;
        long head = playheadLocked() / SLAB;
        long lastSlab = (fileLength - 1) / SLAB;
        long victim = -1;
        double worst = cost(forSlab, head);
        for (Map.Entry<Long, Slab> e : slabs.entrySet()) {
            long i = e.getKey();
            if (e.getValue().pins > 0 || i == 0 || i == lastSlab) continue; // the ends hold the seek tables
            double c = cost(i, head);
            if (c > worst) {
                worst = c;
                victim = i;
            }
        }
        return victim < 0 ? -1 : slabs.remove(victim).slot;
    }

    /** How little a slab matters: what is behind the playhead goes four times sooner than what is ahead. */
    private static double cost(long slab, long head) {
        return slab < head ? (head - slab) * 4.0 : slab - head;
    }

    // ------------------------------------------------------------------------------------------------ requests

    private Wire request(Mirror m, Wire reuse, long from, long to, int spread) throws IOException {
        return request(m, reuse, from, to, spread, null);
    }

    /** Sends one range request, following redirects and remembering where they led. */
    private Wire request(Mirror m, Wire reuse, long from, long to, int spread, Span span) throws IOException {
        URL url = m.resolved != null ? m.resolved : new URL(m.original);
        String firstHost = new URL(m.original).getHost();
        Wire wire = reuse;
        for (int hop = 0; hop < 6; hop++) {
            boolean reused = wire != null && wire.serves(url);
            if (!reused) {
                if (wire != null) wire.close();
                wire = Wire.connect(url, READ_TIMEOUT_MS, spread);
            }
            if (span != null) {
                span.wire = wire;
                if (span.aborted) wire.close();
            }
            Map<String, String> headers = m.headers;
            if (!firstHost.equalsIgnoreCase(url.getHost())) {
                headers = new LinkedHashMap<>(m.headers);
                for (String k : m.headers.keySet()) {
                    String lower = k.toLowerCase(Locale.ROOT);
                    if (lower.equals("cookie") || lower.equals("authorization")) headers.remove(k);
                }
            }
            try {
                wire.get(url, headers, from, to);
            } catch (IOException e) {
                wire.close();
                if (reused && (span == null || !span.aborted)) { // the server had closed the idle connection
                    wire = null;
                    hop--;
                    reuse = null;
                    continue;
                }
                throw e;
            }
            if (wire.status == 301 || wire.status == 302 || wire.status == 303 || wire.status == 307 || wire.status == 308) {
                String location = wire.headers.get("Location");
                wire.finish();
                if (location == null || location.isEmpty()) throw new IOException("Redirect without a target");
                url = new URL(url, location);
                String scheme = url.getProtocol();
                if (!"https".equals(scheme) && (tuning.tlsOnly || !"http".equals(scheme))) throw new IOException("Blocked redirect");
                continue;
            }
            if (wire.status == 206) {
                m.resolved = url;
                m.resolvedAtMs = System.currentTimeMillis();
            }
            return wire;
        }
        throw new IOException("Too many redirects");
    }

    private void awaitLocked(long ms) {
        try {
            lock.wait(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void pause(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void log(String message) {
        TurboCache.log(message);
    }

    @Override public void close() {
        List<Span> open;
        synchronized (lock) {
            if (closed) return;
            closed = true;
            open = new ArrayList<>(spans);
            lock.notifyAll();
        }
        for (Span s : open) s.abort();
        // Writers and readers check closed under the lock; give the ones already past it a moment.
        spawn(() -> {
            pause(1500L);
            store.close();
        });
    }

    /** For when the app ends, where nothing runs later. Windows cannot delete a file that is still open. */
    void closeNow() {
        close();
        store.close();
    }
}
