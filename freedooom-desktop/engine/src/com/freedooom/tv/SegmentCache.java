package com.freedooom.tv;

import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * HLS and DASH arrive as many small files. The player asks for them one at a time, each a full round trip away; this
 * fetches the next ones side by side, keeps what was watched, and finishes a download that breaks off in the middle.
 */
final class SegmentCache {
    private static final int PARALLEL = 6;
    private static final double AHEAD_SEC = 120;
    private static final long MAX_BYTES = 128L * 1024 * 1024; // the engine has 384 MB for everything
    private static final int MAX_SEGMENT = 96 * 1024 * 1024;
    static final int LOOK_BYTES = 384 * 1024; // enough to recognise what a rendition holds

    private static final ExecutorService POOL = Executors.newCachedThreadPool(r -> {
        Thread t = new Thread(r, "lagoon-segment");
        t.setDaemon(true);
        return t;
    });

    static final class Segment {
        final String url;
        final double start, length;

        Segment(String url, double start, double length) {
            this.url = url;
            this.start = start;
            this.length = length;
        }
    }

    /** One segment, readable while it is still downloading. */
    static final class Fetch {
        final String url;
        private byte[] data = new byte[0];
        private int size;
        private long expected = -1L;
        private boolean done;
        private IOException error;
        private String type = "";
        private boolean cancelled;
        private volatile HttpURLConnection conn;
        private final java.util.concurrent.atomic.AtomicInteger readers = new java.util.concurrent.atomic.AtomicInteger();
        private boolean wanted;     // the player waits for this one
        private boolean ranges, trying;
        private boolean held;       // not started yet: the segment before it is still coming
        private int limit = Integer.MAX_VALUE; // stop here until somebody reads on: a rendition the player only looks at
        private final SegmentCache owner;
        private final double seconds;
        private List<Part> parts;   // later stretches that other connections bring

        private Fetch(String url, SegmentCache owner) {
            this.url = url;
            List<Segment> list = owner.playlists.get(owner.listOf.get(url));
            int at = list == null ? -1 : indexOf(list, url);
            this.seconds = at < 0 ? 6 : list.get(at).length;
            this.owner = owner;
        }

        /** Waits for the first bytes (or the end), up to {@code want}; returns how many there are. */
        synchronized int await(int want) throws IOException {
            long deadline = System.currentTimeMillis() + 30_000L;
            if (limit != Integer.MAX_VALUE && want + LOOK_BYTES > limit) {
                limit = want + LOOK_BYTES;
                notifyAll();
            }
            while (size < want && !done && error == null) {
                if (held) deadline = System.currentTimeMillis() + 30_000L;
                long left = deadline - System.currentTimeMillis();
                if (left <= 0) throw new IOException("Segment timed out");
                try {
                    wait(held ? 1000L : left);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Interrupted");
                }
            }
            if (size < want && error != null) throw error;
            return size;
        }

        synchronized int copy(int from, byte[] target) {
            int n = Math.min(target.length, size - from);
            if (n > 0) System.arraycopy(data, from, target, 0, n);
            return n;
        }

        synchronized boolean held() { return held; }

        private synchronized void whole() {
            limit = Integer.MAX_VALUE;
            notifyAll();
        }

        private synchronized void waitAtLimit() throws IOException {
            while (size >= limit && !cancelled) {
                try {
                    wait(1000L);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Interrupted");
                }
            }
        }

        private synchronized boolean partial() { return !done && error == null && limit != Integer.MAX_VALUE; }

        private synchronized boolean looked() { return done || error == null && size >= LOOK_BYTES; }

        /** The player is done with it, or left. */
        void release() { readers.decrementAndGet(); }

        synchronized boolean finished(int at) { return done && at >= size; }
        synchronized long expected() { return done ? size : expected; }
        synchronized String type() { return type; }

        /**
         * The player waits for this segment. Several connections bring it sooner when the server limits each one. On a slow
         * line they only delay its beginning, so the first long one is used to find out which it is.
         */
        private void hurry(Map<String, String> headers) {
            synchronized (this) {
                wanted = true;
                if (done || error != null || parts != null || !ranges || trying || owner.splitting == NO || limit != Integer.MAX_VALUE) return;
                if (owner.splitting == YES) {
                    split(headers);
                    return;
                }
                trying = true;
            }
            POOL.execute(() -> trySplitting(headers));
        }

        private void trySplitting(Map<String, String> headers) {
            try {
                Thread.sleep(300);
                boolean shared = owner.othersRunning(this);
                long before = arrived();
                Thread.sleep(400);
                double alone = (arrived() - before) / 0.4;
                if (shared || owner.othersRunning(this)) return; // sharing the line would make any change look like a success
                synchronized (this) {
                    if (done || error != null || alone <= 0 || expected - size < alone * 1.5) return; // nearly here anyway
                    // One connection that keeps well ahead of the film is enough, and trying costs a slow line dearly.
                    double film = expected / Math.max(1.0, seconds);
                    if (alone > film * 1.6) return;
                    split(headers);
                    if (parts == null) return;
                }
                Thread.sleep(500);
                before = arrived();
                Thread.sleep(500);
                boolean fair = !owner.othersRunning(this);
                synchronized (this) {
                    if (done || error != null || parts == null) return;
                    double together = (arrived() - before) / 0.5;
                    if (!fair && together > alone * 1.4) return;
                    // Just after a skip the line still delivers what was cancelled, and one connection looks slower than it is.
                    if (together > alone * 1.4 && together <= owner.bestAlone * 1.4) return;
                    owner.splitting = together > alone * 1.4 ? YES : NO;
                    if (owner.splitting == NO && size < border()) {
                        for (Part p : parts) if (p.conn != null) disconnectLater(p.conn);
                        parts = null; // the first connection still has the whole segment coming
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                synchronized (this) {
                    trying = false;
                }
            }
        }

        private static void disconnectLater(HttpURLConnection c) {
            POOL.execute(c::disconnect); // can wait seconds for a read that is under way
        }

        private synchronized long arrived() {
            long n = size;
            if (parts != null) for (Part p : parts) if (p.start + p.filled > size) n += p.filled;
            return n;
        }

        private synchronized void split(Map<String, String> headers) {
            if (done || error != null || parts != null || !ranges || expected < 0 || expected > MAX_SEGMENT) return;
            int left = (int) expected - size, count = Math.min(4, left / (384 * 1024));
            if (count < 2) return;
            data = Arrays.copyOf(data, (int) expected);
            parts = new ArrayList<>();
            for (int i = 1; i < count; i++) {
                Part p = new Part(size + (int) ((long) left * i / count), size + (int) ((long) left * (i + 1) / count));
                parts.add(p);
            }
            for (Part p : new ArrayList<>(parts)) POOL.execute(() -> fetchPart(p, headers));
        }

        private void fetchPart(Part p, Map<String, String> headers) {
            for (int attempt = 0; attempt < 3; attempt++) {
                HttpURLConnection c = null;
                boolean clean = false;
                try {
                    int at = p.start + p.filled;
                    c = p.conn = StreamProxy.open(url, headers, "bytes=" + at + "-" + (p.end - 1));
                    if (c.getResponseCode() != 206) throw new IOException("No range");
                    byte[] b = new byte[64 * 1024];
                    try (InputStream in = c.getInputStream()) {
                        for (int n; p.filled < p.end - p.start && (n = in.read(b)) >= 0;) {
                            synchronized (this) {
                                if (cancelled || parts == null || !parts.contains(p)) return;
                                n = Math.min(n, p.end - p.start - p.filled);
                                System.arraycopy(b, 0, data, p.start + p.filled, n);
                                p.filled += n;
                                join();
                            }
                        }
                    }
                    if (p.filled >= p.end - p.start) {
                        clean = true;
                        return;
                    }
                } catch (IOException e) {
                    // Try again from where it broke off.
                } finally {
                    if (c != null && !clean) c.disconnect();
                }
            }
            synchronized (this) {
                p.failed = true;
                notifyAll();
            }
        }

        /** Counts the parts that now follow on without a gap. */
        private synchronized void join() {
            if (parts != null) for (Part p : parts) if (p.start <= size) size = Math.max(size, p.start + p.filled);
            notifyAll();
        }

        /** The first byte another connection is bringing, or the end. */
        private synchronized int border() {
            return parts == null || parts.isEmpty() ? Integer.MAX_VALUE : parts.get(0).start;
        }

        /** Waits for the other connections. False when one gave up; the rest is then fetched in the plain way. */
        private synchronized boolean joined() throws IOException {
            while (size < expected) {
                if (cancelled) throw new IOException("Cancelled");
                for (Part p : parts) {
                    if (p.failed && p.start + p.filled == size) {
                        parts = null;
                        ranges = false;
                        return false;
                    }
                }
                try {
                    wait(1000L);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Interrupted");
                }
            }
            return true;
        }

        private synchronized void append(byte[] b, int n) throws IOException {
            n = Math.min(n, border() - size); // beyond that another connection has it
            if (n <= 0) return;
            if (size + n > MAX_SEGMENT) throw new IOException("Segment too large");
            if (size + n > data.length) {
                long hint = expected > size + n ? expected : Math.max(size + n, data.length * 2L);
                data = Arrays.copyOf(data, (int) Math.min(MAX_SEGMENT, Math.max(64 * 1024, hint)));
            }
            System.arraycopy(b, 0, data, size, n);
            size += n;
            join();
        }

        private void cancel() {
            synchronized (this) {
                if (done) return;
                cancelled = true;
                error = new IOException("Cancelled");
                notifyAll();
            }
            HttpURLConnection c = conn;
            if (c != null) disconnectLater(c);
            synchronized (this) {
                if (parts != null) for (Part p : parts) if (p.conn != null) disconnectLater(p.conn);
            }
        }

        private void run(Map<String, String> headers) {
            IOException last = null;
            for (int attempt = 0; attempt < 4; attempt++) {
                synchronized (this) {
                    if (cancelled) return;
                }
                HttpURLConnection c = null;
                boolean drained = false;
                try {
                    int from = size;
                    c = conn = StreamProxy.open(url, headers, from > 0 ? "bytes=" + from + "-" : null);
                    int code = c.getResponseCode();
                    if (code >= 400) throw new IOException("HTTP " + code);
                    synchronized (this) {
                        if (code != 206 && from > 0) size = 0; // no ranges here: start this segment again
                        long length = c.getContentLengthLong();
                        expected = length < 0 ? -1L : size + length;
                        if (c.getContentType() != null) type = c.getContentType();
                        ranges = attempt == 0 && (code == 206 || "bytes".equalsIgnoreCase(c.getHeaderField("Accept-Ranges")));
                        if (wanted) hurry(headers);
                    }
                    byte[] b = new byte[64 * 1024];
                    try (InputStream in = c.getInputStream()) {
                        long since = System.nanoTime();
                        int sinceSize = size;
                        for (int n; size < border() && (n = in.read(b)) >= 0;) {
                            if (n > 0) append(b, n);
                            owner.lastBytesMs = System.currentTimeMillis();
                            waitAtLimit();
                            long ns = System.nanoTime() - since;
                            if (ns < 400_000_000L) continue;
                            if (border() == Integer.MAX_VALUE) owner.bestAlone = Math.max(owner.bestAlone, (size - sinceSize) * 1e9 / ns);
                            since += ns;
                            sinceSize = size;
                        }
                    }
                    boolean split = border() != Integer.MAX_VALUE;
                    if (split) {
                        if (size < border()) throw new IOException("Segment broke off");
                        c.disconnect(); // the rest of its answer is not needed
                        if (!joined()) throw new IOException("Segment broke off");
                    }
                    synchronized (this) {
                        if (expected >= 0 && size < expected) throw new IOException("Segment broke off");
                        done = true;
                        drained = true;
                        notifyAll();
                    }
                    return;
                } catch (IOException e) {
                    last = e;
                    String message = String.valueOf(e.getMessage());
                    if (message.equals("HTTP 404") || message.equals("HTTP 410")) break;
                } finally {
                    if (c != null && !drained) c.disconnect();
                }
                try {
                    Thread.sleep(200L << attempt);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
            synchronized (this) {
                if (error == null) error = last != null ? last : new IOException("Failed");
                notifyAll();
            }
        }

        private synchronized boolean failed() { return error != null; }
        private synchronized boolean running() { return !done && error == null && !held; }
    }

    private static final class Part {
        final int start, end;
        volatile int filled;
        boolean failed;
        volatile HttpURLConnection conn;

        Part(int start, int end) {
            this.start = start;
            this.end = end;
        }
    }

    private final Map<String, String> headers;
    private final Map<String, List<Segment>> playlists = new LinkedHashMap<>();
    private final Map<String, String> listOf = new HashMap<>(); // segment -> its playlist
    private final LinkedHashMap<String, Fetch> fetches = new LinkedHashMap<>(32, 0.75f, true);
    private String current = "";  // playlist the player reads from
    private int position;         // and where in it
    private static final int UNKNOWN = 0, YES = 1, NO = 2;
    private volatile int splitting = UNKNOWN; // whether several connections bring one segment sooner
    private volatile double bestAlone; // bytes per second one connection has reached
    private int jumpingTo = -1;   // segment the player was just sent to
    private String pointedAt;     // segment loaded only because the viewer pointed there
    private boolean closed;
    private boolean opening = true; // the player looks into every rendition before it plays one
    private volatile long lastBytesMs = System.currentTimeMillis();

    SegmentCache(Map<String, String> headers) {
        this.headers = headers;
    }

    synchronized void playlist(String url, List<Segment> segments) {
        if (segments.isEmpty()) return;
        playlists.put(url, segments);
        for (Segment s : segments) listOf.put(s.url, url);
    }

    /** Starts a segment the player will want while it opens the film. {@code whole}: it is going to play this one. */
    synchronized void warm(String url, boolean whole) {
        if (closed || !opening || !listOf.containsKey(url)) return;
        Fetch f = fetches.get(url);
        if (f == null) {
            f = new Fetch(url, this);
            if (!whole) f.limit = LOOK_BYTES;
            fetches.put(url, f);
            launch(f);
        } else if (whole) {
            f.whole();
        }
    }

    /** Whether everything the player looks at while it opens the film has begun to arrive. */
    synchronized boolean looked() {
        for (Fetch f : fetches.values()) if (!f.looked()) return false;
        return !fetches.isEmpty();
    }

    /** The segment that plays at this moment of a playlist, or null. */
    synchronized String at(String playlist, double seconds) {
        List<Segment> segments = playlists.get(playlist);
        if (segments != null) for (Segment s : segments) if (seconds < s.start + s.length) return s.url;
        return null;
    }

    /** The player has chosen what to play. Drops what it only looked at. */
    synchronized void opened() {
        opening = false;
        for (Iterator<Map.Entry<String, Fetch>> it = fetches.entrySet().iterator(); it.hasNext();) {
            Fetch f = it.next().getValue();
            if (!f.partial()) continue;
            if (f.readers.get() > 0) {
                f.whole();
            } else {
                f.cancel();
                it.remove();
            }
        }
        ahead();
    }

    long lastBytesMs() {
        return lastBytesMs;
    }

    synchronized boolean knows(String url) {
        return listOf.containsKey(url);
    }

    /** The segment the player wants now. Also starts the ones after it. */
    Fetch request(String url, boolean mayHold) {
        synchronized (this) {
            String list = listOf.get(url);
            if (list != null) {
                List<Segment> segments = playlists.get(list);
                int at = indexOf(segments, url);
                if (opening && at > 1) opened(); // opening never goes further than the second one
                Fetch before = at > 0 ? fetches.get(segments.get(at - 1).url) : null;
                // The player opens the next segment while it still reads this one. On a slow line that halves the speed of
                // the one it needs first, so the next one waits its turn.
                if (mayHold && !opening && splitting != YES && before != null && before.running() && before.readers.get() > 0 && jumpingTo != at
                        && (fetches.get(url) == null || fetches.get(url).held())) {
                    Fetch f = fetches.get(url) != null ? fetches.get(url) : new Fetch(url, this);
                    f.held = true;
                    f.readers.incrementAndGet();
                    fetches.put(url, f);
                    current = list;
                    position = at;
                    return f;
                }
                boolean jumped = list.equals(current) && (at < position || at > position + 1 || at == jumpingTo);
                jumpingTo = -1;
                current = list;
                position = Math.max(0, at);
                if (jumped) dropFar(segments, at, true); // its new request shows that it has let go of the old ones
            }
            Fetch f = start(url);
            f.readers.incrementAndGet();
            if (!opening) f.whole();
            f.hurry(headers);
            ahead();
            return f;
        }
    }

    /** Loads the segment the viewer points at. With {@code going} the player is on its way there: drop the others. */
    synchronized void hint(double seconds, boolean going) {
        List<Segment> segments = playlists.get(current);
        if (segments == null || closed) return;
        for (int i = 0; i < segments.size(); i++) {
            Segment s = segments.get(i);
            if (seconds >= s.start + s.length) continue;
            Fetch before = pointedAt == null || pointedAt.equals(s.url) ? null : fetches.get(pointedAt);
            if (before != null && before.running() && before.readers.get() == 0) {
                before.cancel();
                fetches.remove(pointedAt);
            }
            if (going) {
                jumpingTo = i;
                dropFar(segments, i, false);
            }
            boolean near = i >= position && i <= position + 2;
            pointedAt = near || going ? null : s.url;
            start(s.url).hurry(headers);
            ahead();
            return;
        }
    }

    private synchronized boolean othersRunning(Fetch but) {
        for (Fetch f : fetches.values()) if (f != but && f.running()) return true;
        return false;
    }

    boolean isArriving() {
        synchronized (this) {
            for (Fetch f : fetches.values()) {
                synchronized (f) {
                    if (f.running() && f.size > 0) return true;
                }
            }
        }
        return System.currentTimeMillis() - lastBytesMs < 4000L;
    }

    synchronized void close() {
        closed = true;
        for (Fetch f : fetches.values()) f.cancel();
        fetches.clear();
    }

    private static int indexOf(List<Segment> segments, String url) {
        for (int i = 0; i < segments.size(); i++) if (segments.get(i).url.equals(url)) return i;
        return -1;
    }

    private Fetch start(String url) {
        Fetch f = fetches.get(url);
        if (f != null && !f.failed() && !f.held) return f;
        Fetch fresh = f != null && f.held ? f : new Fetch(url, this);
        synchronized (fresh) {
            fresh.held = false;
            fresh.notifyAll();
        }
        if (fresh != f) fetches.put(url, fresh);
        launch(fresh);
        return fresh;
    }

    private void launch(Fetch fresh) {
        POOL.execute(() -> {
            fresh.run(headers);
            lastBytesMs = System.currentTimeMillis();
            synchronized (this) {
                ahead(); // a connection is free again
            }
        });
    }

    private void ahead() {
        List<Segment> segments = playlists.get(current);
        if (segments == null || closed || opening) return;
        int running = 0, front = position;
        long bytes = 0;
        for (Fetch f : fetches.values()) {
            if (f.running()) running++;
            synchronized (f) {
                bytes += f.data.length;
            }
        }
        for (; front < segments.size(); front++) {
            Fetch f = fetches.get(segments.get(front).url);
            if (f == null || f.held || f.running() || f.failed()) break;
        }
        boolean reading = false;
        for (Fetch f : fetches.values()) reading |= f.running() && f.readers.get() > 0;
        for (Fetch f : new ArrayList<>(fetches.values())) {
            // Its turn comes when the player has everything it was reading before, whatever else is loading for later.
            if (f.held() && (!reading || splitting == YES)) {
                start(f.url).hurry(headers);
                running++;
            }
        }
        // The first segment that is not here yet gets the line. Only with some of the film in hand do more run beside it:
        // on a slow line six at once would mean that each arrives six times later.
        int inHand = front - position;
        int most = splitting == NO ? (inHand <= 3 ? 1 : 2) : inHand <= 0 ? 1 : inHand == 1 ? 2 : inHand <= 3 ? 3 : PARALLEL;
        double until = segments.get(Math.min(position, segments.size() - 1)).start + AHEAD_SEC;
        for (int i = position + 1; i < segments.size() && running < most && bytes < MAX_BYTES; i++) {
            Segment s = segments.get(i);
            if (s.start > until) break;
            if (fetches.get(s.url) != null) continue; // here, on its way, or failed: the player's own request retries a failed one
            start(s.url);
            running++;
        }
        Fetch first = front < segments.size() ? fetches.get(segments.get(front).url) : null;
        if (first != null && inHand <= 2) first.hurry(headers);
        if (bytes >= MAX_BYTES) trim(segments);
    }

    /** Never cuts off a segment the player is in the middle of: mpv 0.42 then hangs. */
    private void dropFar(List<Segment> segments, int at, boolean alsoRead) {
        for (Iterator<Map.Entry<String, Fetch>> it = fetches.entrySet().iterator(); it.hasNext();) {
            Fetch f = it.next().getValue();
            int i = indexOf(segments, f.url);
            if ((f.running() || f.held()) && i != at && (alsoRead || f.readers.get() == 0)) {
                f.cancel();
                it.remove();
            }
        }
    }

    /** Forgets the least recently used segments until a quarter of the room is free, never the next few. */
    private void trim(List<Segment> segments) {
        long bytes = 0;
        for (Fetch f : fetches.values()) synchronized (f) { bytes += f.data.length; }
        for (Iterator<Map.Entry<String, Fetch>> it = fetches.entrySet().iterator(); it.hasNext() && bytes > MAX_BYTES * 3 / 4;) {
            Fetch f = it.next().getValue();
            int i = indexOf(segments, f.url);
            if (f.running() || (i >= position && i <= position + 3)) continue;
            synchronized (f) {
                bytes -= f.data.length;
            }
            it.remove();
        }
    }
}
