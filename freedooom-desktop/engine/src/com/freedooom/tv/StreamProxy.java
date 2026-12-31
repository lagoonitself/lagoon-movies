package com.freedooom.tv;

import com.sun.net.httpserver.HttpExchange;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Loopback playback proxy for mpv. Desktop equivalent of the TV player's DataSource stack:
 *
 *   progressive (MKV/MP4):  mpv -> /p/{sid}/video.mkv -> ParallelRangeFetcher (adaptive parallel HTTP-206 workers,
 *                           head/tail caches, fast-host passthrough) — same decision as ParallelRangeDataSource.open()
 *   HLS/DASH:               mpv -> /h/{sid}/{url}.m3u8 -> playlists rewritten so every playlist, key, init map and
 *                           segment request carries the stream's headers; disguised image-prefixed segments are
 *                           stripped like StripPrefixDataSource.
 */
final class StreamProxy {
    private static final int CONNECT_TIMEOUT_MS = 7000;
    private static final int READ_TIMEOUT_MS = 12000;
    private static final int PEEK_SIZE = 2048;
    private static final Pattern URI_ATTR = Pattern.compile("URI=\"([^\"]*)\"");
    private static final SecureRandom RNG = new SecureRandom();

    static final class Session {
        final String id;
        final String url;
        final Map<String, String> headers;
        final boolean hls;
        volatile long totalLen = -1L;
        volatile double lastMbps;
        volatile int lastWorkers;
        volatile long startedMs; // when the player got it
        final long preparedMs = System.currentTimeMillis();
        volatile String segmentType; // of segments that could be passed on as they are
        final SegmentCache segments;
        /** Playlists and keys fetched ahead of the player, by address. */
        final Map<String, java.util.concurrent.Future<Small>> small = new ConcurrentHashMap<>();
        volatile long smallMs;
        volatile boolean smallFailed;
        /** Per stream, so that a dead server does not take the connections of the next one. */
        final java.util.concurrent.Semaphore smallAtOnce = new java.util.concurrent.Semaphore(12);
        volatile TurboFile film;
        final java.util.List<StreamSniffer.StreamInfo> copies = new java.util.concurrent.CopyOnWriteArrayList<>();

        Session(String id, String url, Map<String, String> headers, boolean hls) {
            this.id = id;
            this.url = url;
            this.headers = headers;
            this.hls = hls;
            this.segments = hls ? new SegmentCache(headers) : null;
        }
    }

    /** A small file, complete in memory. */
    private static final class Small {
        final byte[] body;
        final String type, url, text; // text only for playlists

        Small(byte[] body, String type, String url) {
            this.body = body;
            this.type = type;
            this.url = url;
            String t = new String(body, 0, Math.min(body.length, 64), StandardCharsets.UTF_8).replace("\ufeff", "").stripLeading();
            this.text = t.startsWith("#EXTM3U") ? new String(body, StandardCharsets.UTF_8).replace("\ufeff", "").stripLeading() : null;
        }
    }

    private final Map<String, Session> sessions = new ConcurrentHashMap<>();
    private static final int MAX_SMALL = 8 * 1024 * 1024;
    private static final long PREPARED_MS = 3 * 60 * 1000L;
    /** Opening one film takes about forty small files. One after another that is eight seconds, together less than one. */
    private static final java.util.concurrent.ExecutorService SMALL_POOL =
        java.util.concurrent.Executors.newCachedThreadPool(r -> {
            Thread t = new Thread(r, "lagoon-hls-open");
            t.setDaemon(true);
            return t;
        });
    /** Streams opened before a player asks for them, by address. The newest is last. */
    private final LinkedHashMap<String, Session> prepared = new LinkedHashMap<>();
    private static final int MAX_PREPARED = 3;
    /** For each of three films, on a computer without room on its disk. With the segments below, the engine has 384 MB. */
    private static final int MEMORY_MB = 36;
    private volatile TurboCache films = new TurboCache(null, 0L, MEMORY_MB, new TurboFile.Tuning());

    /** Keeps films on disk instead of in memory, so the whole film can be ahead of the player. */
    void useDisk(java.io.File dir) {
        films = new TurboCache(dir, 6L * 1024 * 1024 * 1024, MEMORY_MB, new TurboFile.Tuning());
    }

    /** Opens a film the viewer is looking at, up to the point where it would start. */
    void prepare(String url, Map<String, String> headers, double resumeSec) {
        films.prepare(url, headers, resumeSec);
    }

    /** The same for a playlist: fetches everything the player will ask for while it opens it. */
    synchronized void prepareHls(String url, Map<String, String> headers, double resumeSec) {
        Session s = prepared.get(url);
        if (s != null && System.currentTimeMillis() - s.preparedMs < PREPARED_MS) return;
        if (s != null) prepared.remove(url).segments.close();
        while (prepared.size() >= MAX_PREPARED) {
            java.util.Iterator<Session> oldest = prepared.values().iterator();
            oldest.next().segments.close();
            oldest.remove();
        }
        s = newSession(url, headers, true);
        prepared.put(url, s);
        openAhead(s, resumeSec);
    }

    /** Whether a player could open this prepared stream now without waiting for its server. */
    synchronized boolean openable(String url, boolean hls, double resumeSec) {
        if (hls) {
            Session s = prepared.get(url);
            return s != null && openable(s);
        }
        TurboFile f = films.peek(url);
        return f != null && f.indexed && (f.index != null ? f.ready(resumeSec) : f.has(0, 1024 * 1024));
    }

    boolean refused(String url) {
        return films.refused(url);
    }

    synchronized boolean preparing(String url, boolean hls) {
        Session s = hls ? prepared.get(url) : null;
        return hls ? s != null && !s.smallFailed : films.peek(url) != null;
    }

    /** The same for the stream a player is opening. */
    boolean openable(String sid, double resumeSec) {
        Session s = sessions.get(sid);
        if (s == null) return false;
        return s.segments != null ? openable(s) : openable(s.url, false, resumeSec);
    }

    private static boolean openable(Session s) {
        if (s.smallFailed || s.small.isEmpty()) return false;
        for (java.util.concurrent.Future<Small> f : s.small.values()) if (!f.isDone()) return false;
        return s.segments.looked();
    }

    synchronized void dropPrepared() {
        for (Session s : prepared.values()) s.segments.close();
        prepared.clear();
    }

    private synchronized Session takePrepared(String url) {
        Session s = prepared.remove(url);
        if (s == null || System.currentTimeMillis() - s.preparedMs < PREPARED_MS) return s;
        s.segments.close();
        return null;
    }

    private static Session newSession(String url, Map<String, String> headers, boolean playlist) {
        byte[] raw = new byte[12];
        RNG.nextBytes(raw);
        Map<String, String> h = new LinkedHashMap<>();
        if (headers != null) {
            for (Map.Entry<String, String> e : headers.entrySet()) {
                if (e.getKey() != null && e.getValue() != null && !e.getValue().isEmpty()) h.put(e.getKey(), e.getValue());
            }
        }
        return new Session(Base64.getUrlEncoder().withoutPadding().encodeToString(raw), url, h, playlist);
    }

    /** Fetches the playlist, then every rendition's playlist at once, then the beginning of each rendition. */
    private void openAhead(Session s, double resumeSec) {
        fetchSmall(s, s.url, main -> {
            if (main.text == null) return;
            if (!main.text.contains("#EXT-X-STREAM-INF")) {
                beginningOf(s, main, true, resumeSec);
                return;
            }
            HlsMaster master = HlsMaster.parse(main.text);
            for (String ref : master.all) {
                String abs = resolve(main.url, ref);
                boolean plays = master.likely.contains(ref);
                if (abs != null) fetchSmall(s, abs, list -> beginningOf(s, list, plays, resumeSec));
            }
        });
    }

    private void beginningOf(Session s, Small list, boolean plays, double resumeSec) {
        if (list.text == null) return;
        for (String raw : list.text.split("\r?\n")) {
            String line = raw.trim();
            if (line.startsWith("#EXTINF")) break; // later keys are fetched when their time comes
            if (!line.startsWith("#EXT-X-KEY") && !line.startsWith("#EXT-X-MAP")) continue;
            Matcher m = URI_ATTR.matcher(line);
            String abs = m.find() && !m.group(1).startsWith("data:") && !m.group(1).startsWith("skd:") ? resolve(list.url, m.group(1)) : null;
            if (abs != null && !line.contains("BYTERANGE")) fetchSmall(s, abs, x -> {});
        }
        java.util.List<SegmentCache.Segment> segments = segmentsOf(list.text, list.url);
        if (segments.isEmpty()) return;
        s.segments.playlist(list.url, segments);
        // The player looks at the first two pieces of each rendition, then goes to where the viewer left off.
        s.segments.warm(segments.get(0).url, plays && resumeSec < 1);
        if (segments.size() > 1) s.segments.warm(segments.get(1).url, false);
        String there = plays && resumeSec >= 1 ? s.segments.at(list.url, resumeSec) : null;
        if (there != null) s.segments.warm(there, true);
    }

    private void fetchSmall(Session s, String url, java.util.function.Consumer<Small> then) {
        java.util.concurrent.FutureTask<Small> task = new java.util.concurrent.FutureTask<>(() -> {
            HttpURLConnection c = open(url, s.headers, null);
            int code = c.getResponseCode();
            if (code != 200) {
                c.disconnect();
                throw new IOException("HTTP " + code);
            }
            try (InputStream in = c.getInputStream()) {
                Small small = new Small(DesktopMain.readAll(in, MAX_SMALL), c.getContentType() == null ? "" : c.getContentType(), c.getURL().toString());
                s.smallMs = System.currentTimeMillis();
                return small;
            }
        });
        if (s.small.putIfAbsent(url, task) != null) return;
        SMALL_POOL.execute(() -> {
            s.smallAtOnce.acquireUninterruptibly();
            try {
                task.run();
            } finally {
                s.smallAtOnce.release();
            }
            try {
                then.accept(task.get());
            } catch (Exception e) {
                s.smallFailed = true;
                s.small.remove(url, task); // the player's own request tries again
            }
        });
    }

    /** Answers with a file that was fetched ahead. False when there is none and the plain path has to. */
    private boolean serveSmall(HttpExchange ex, Session s, String target) throws IOException {
        java.util.concurrent.Future<Small> f = s.small.get(target);
        if (f == null) return false;
        Small small;
        try {
            small = f.get(READ_TIMEOUT_MS + CONNECT_TIMEOUT_MS, java.util.concurrent.TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        } catch (Exception e) {
            s.small.remove(target, f);
            return false;
        }
        if (small.text == null) {
            if (StreamSniffer.findDisguisedMediaOffset(small.body, small.body.length) > 0 || small.type.startsWith("image/")) return false;
            sendBytes(ex, small.body, small.type);
            return true;
        }
        // A live playlist changes, so only its first answer comes from here.
        if (!small.text.contains("#EXT-X-STREAM-INF") && !small.text.contains("#EXT-X-ENDLIST")) s.small.remove(target, f);
        byte[] out = rewritePlaylist(small.text, small.url, s).getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Cache-Control", "no-store");
        sendBytes(ex, out, "application/vnd.apple.mpegurl");
        return true;
    }

    /** The player has the film open and has chosen its picture and sound. */
    void opened(String sid) {
        Session s = sessions.get(sid);
        if (s != null && s.segments != null) s.segments.opened();
    }

    /** Milliseconds since the server last sent anything, -1 when that is not known. */
    long silentMs(String sid) {
        Session s = sessions.get(sid);
        if (s == null) return -1L;
        long last = s.segments != null ? Math.max(s.smallMs, s.segments.lastBytesMs()) : s.film != null ? s.film.lastBytesMs() : s.startedMs;
        return System.currentTimeMillis() - Math.max(last, s.startedMs);
    }

    /** The viewer points at this moment on the timeline. */
    void hint(String sid, double seconds) {
        Session s = sessions.get(sid);
        if (s == null) return;
        if (s.segments != null) s.segments.hint(seconds, false);
        else if (s.film != null) s.film.hintTime(seconds);
    }

    /** Whether the engine keeps the long buffer for this stream, so the player needs only a short one. */
    boolean buffers(String sid) {
        Session s = sessions.get(sid);
        return s != null && (s.film != null || s.segments != null);
    }

    /** Whether this moment is already on this computer. */
    boolean ready(String sid, double seconds) {
        Session s = sessions.get(sid);
        return s != null && s.film != null && s.film.ready(seconds);
    }

    /** The player is being sent here right now. */
    void jump(String sid, double seconds) {
        Session s = sessions.get(sid);
        if (s == null) return;
        if (s.segments != null) s.segments.hint(seconds, true);
        else if (s.film != null) s.film.jumpTime(seconds);
    }

    /** Other sources that list a file of the same size. The engine compares the contents before using them. */
    void addCopies(String sid, java.util.List<StreamSniffer.StreamInfo> copies) {
        Session s = sessions.get(sid);
        if (s == null) return;
        s.copies.addAll(copies);
        if (s.film != null) for (StreamSniffer.StreamInfo copy : copies) s.film.addMirror(copy.url, copy.headers);
    }

    void setDuration(String sid, double seconds) {
        Session s = sessions.get(sid);
        if (s != null && s.film != null) s.film.setDuration(seconds);
    }

    /** True while bytes keep coming, however slowly: waiting is better than starting over elsewhere. */
    boolean isArriving(String sid) {
        Session s = sessions.get(sid);
        if (s == null) return false;
        return s.segments != null ? s.segments.isArriving() : s.film != null && s.film.isArriving();
    }

    void close() {
        films.close();
    }

    /** Registers a stream and returns the loopback URL mpv should open. */
    String register(String url, Map<String, String> headers, boolean hls, boolean dash) {
        return register(url, headers, hls, dash, 0);
    }

    String register(String url, Map<String, String> headers, boolean hls, boolean dash, double resumeSec) {
        boolean playlist = hls || dash;
        Session s = hls ? takePrepared(url) : null;
        if (s == null) {
            s = newSession(url, headers, playlist);
            if (hls) openAhead(s, resumeSec);
        }
        s.startedMs = System.currentTimeMillis();
        String sid = s.id;
        sessions.put(sid, s);
        String base = "http://127.0.0.1:" + DesktopMain.port;
        if (playlist) {
            return base + "/h/" + sid + "/" + encodeUrl(url) + (dash ? ".mpd" : ".m3u8");
        }
        return base + "/p/" + sid + "/" + progressiveName(url);
    }

    void clear() {
        sessions.clear();
    }

    private static final java.util.concurrent.ScheduledExecutorService REAPER =
        java.util.concurrent.Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "freedooom-proxy-reaper");
            t.setDaemon(true);
            return t;
        });

    /** Forgets a session shortly after its player is gone (mpv may still be finishing in-flight reads). */
    void remove(String sid) {
        if (sid == null) return;
        Session s = sessions.get(sid);
        if (s != null && s.film != null) s.film.park();
        if (s != null && s.segments != null) s.segments.close();
        REAPER.schedule(() -> sessions.remove(sid), 20, java.util.concurrent.TimeUnit.SECONDS);
    }

    /** Session id of a URL returned by {@link #register}. */
    static String sidOf(String proxyUrl) {
        String[] parts = proxyUrl.split("/");
        // http: "" 127.0.0.1:port p|h sid name
        return parts.length > 4 ? parts[4] : "";
    }

    /** Loopback URL for an external subtitle, fetched with the stream session's headers. */
    String subtitleUrl(String sid, String url, String ext) {
        return "http://127.0.0.1:" + DesktopMain.port + "/h/" + sid + "/" + encodeUrl(url) + "." + ext;
    }

    Session session(String sid) {
        return sessions.get(sid);
    }

    private static String progressiveName(String url) {
        String lower = url.toLowerCase(Locale.ROOT);
        int q = lower.indexOf('?');
        if (q >= 0) lower = lower.substring(0, q);
        if (lower.endsWith(".mp4") || lower.endsWith(".m4v")) return "video.mp4";
        if (lower.endsWith(".webm")) return "video.webm";
        if (lower.endsWith(".avi")) return "video.avi";
        if (lower.endsWith(".ts")) return "video.ts";
        return "video.mkv";
    }

    private static String contentTypeFor(String name) {
        if (name.endsWith(".mp4")) return "video/mp4";
        if (name.endsWith(".webm")) return "video/webm";
        if (name.endsWith(".ts")) return "video/mp2t";
        if (name.endsWith(".mkv")) return "video/x-matroska";
        return "application/octet-stream";
    }

    static String encodeUrl(String url) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(url.getBytes(StandardCharsets.UTF_8));
    }

    static String decodeUrl(String b64) {
        return new String(Base64.getUrlDecoder().decode(b64), StandardCharsets.UTF_8);
    }

    // ---------------------------------------------------------------- progressive

    void handleProgressive(HttpExchange ex) throws IOException {
        try {
            String[] parts = ex.getRequestURI().getRawPath().split("/");
            // ["", "p", sid, name]
            Session s = parts.length >= 4 ? sessions.get(parts[2]) : null;
            if (s == null) {
                ex.sendResponseHeaders(404, -1);
                return;
            }
            String name = parts[3];
            long[] range = parseRange(ex.getRequestHeaders().getFirst("Range"));
            boolean hasRange = range != null;
            long start = hasRange ? range[0] : 0L;
            long reqLen = hasRange && range[1] >= 0 ? (range[1] - start + 1) : -1L;
            boolean head = "HEAD".equalsIgnoreCase(ex.getRequestMethod());

            if (TurboCache.supports(s.url) && serveTurbo(ex, s, name, start, reqLen, hasRange, head)) return;
            if (ParallelRangeFetcher.shouldAccelerateUrl(s.url, reqLen)) {
                serveAccelerated(ex, s, name, start, reqLen, hasRange, head);
            } else {
                servePassthrough(ex, s.url, s.headers, ex.getRequestHeaders().getFirst("Range"), head, contentTypeFor(name));
            }
        } catch (IOException e) {
            // Client (mpv) went away or upstream failed after headers were sent.
            DesktopMain.log("Proxy: " + e.getClass().getSimpleName() + " " + e.getMessage());
        } finally {
            ex.close();
        }
    }

    /** Serves from the shared film store. False when this server cannot do ranges and the plain path has to. */
    private boolean serveTurbo(HttpExchange ex, Session s, String name, long start, long reqLen,
                               boolean hasRange, boolean head) throws IOException {
        TurboFile film;
        try {
            film = films.get(s.url, s.headers);
        } catch (IOException e) {
            DesktopMain.log("Turbo open failed (" + StreamBackend.safeHost(s.url) + "): " + e.getMessage());
            return false;
        }
        if (film == null) return false;
        if (s.film != film) {
            s.film = film;
            for (StreamSniffer.StreamInfo copy : s.copies) film.addMirror(copy.url, copy.headers);
        }
        long total = film.length();
        s.totalLen = total;
        if (start >= total) {
            ex.getResponseHeaders().set("Content-Range", "bytes */" + total);
            ex.sendResponseHeaders(416, -1);
            return true;
        }
        long len = reqLen > 0 ? Math.min(reqLen, total - start) : total - start;
        ex.getResponseHeaders().set("Content-Type", contentTypeFor(name));
        ex.getResponseHeaders().set("Accept-Ranges", "bytes");
        if (hasRange) ex.getResponseHeaders().set("Content-Range", "bytes " + start + "-" + (start + len - 1) + "/" + total);
        if (head) {
            ex.getResponseHeaders().set("Content-Length", String.valueOf(len));
            ex.sendResponseHeaders(hasRange ? 206 : 200, -1);
            return true;
        }
        ex.sendResponseHeaders(hasRange ? 206 : 200, len);
        byte[] buf = new byte[256 * 1024];
        try (TurboFile.Reader reader = film.reader(start); OutputStream os = ex.getResponseBody()) {
            for (long left = len; left > 0;) {
                int n = reader.read(buf, 0, (int) Math.min(buf.length, left));
                if (n < 0) break;
                os.write(buf, 0, n);
                left -= n;
                double mbps = film.throughputMbps();
                if (mbps > 0) s.lastMbps = mbps;
                s.lastWorkers = film.activeConnections();
            }
        }
        return true;
    }

    private void serveAccelerated(HttpExchange ex, Session s, String name, long start, long reqLen,
                                  boolean hasRange, boolean head) throws IOException {
        ParallelRangeFetcher fetcher = new ParallelRangeFetcher(
            s.url, s.headers, start, reqLen);
        long t0 = System.nanoTime();
        long len;
        try {
            len = fetcher.open();
        } catch (IOException e) {
            fetcher.close();
            DesktopMain.log("Proxy open failed (" + StreamBackend.safeHost(s.url) + " @" + start + "): " + e.getMessage());
            ex.sendResponseHeaders(502, -1);
            return;
        }
        long sent = 0L;
        try {
            if (reqLen < 0 && len >= 0) s.totalLen = start + len;
            ex.getResponseHeaders().set("Content-Type", contentTypeFor(name));
            ex.getResponseHeaders().set("Accept-Ranges", "bytes");
            int status = 200;
            if (hasRange || start > 0) {
                status = 206;
                String total = s.totalLen > 0 ? String.valueOf(s.totalLen) : "*";
                String end = len >= 0 ? String.valueOf(start + len - 1) : (s.totalLen > 0 ? String.valueOf(s.totalLen - 1) : "");
                ex.getResponseHeaders().set("Content-Range", "bytes " + start + "-" + end + "/" + total);
            }
            if (head) {
                if (len >= 0) ex.getResponseHeaders().set("Content-Length", String.valueOf(len));
                ex.sendResponseHeaders(status, -1);
                return;
            }
            ex.sendResponseHeaders(status, len > 0 ? len : (len == 0 ? -1 : 0));
            if (len == 0) return;
            byte[] buf = new byte[256 * 1024];
            try (OutputStream os = ex.getResponseBody()) {
                long reopenedAt = -1;
                while (true) {
                    int want = buf.length;
                    if (len > 0) {
                        long left = len - sent;
                        if (left <= 0) break;
                        if (left < want) want = (int) left;
                    }
                    int n = fetcher.read(buf, 0, want);
                    // A reader can catch up with the v9 chunk queue on a very fast source.
                    // Finish the promised HTTP range without replaying bytes or retrying a stalled offset.
                    if (n < 0 && len > sent && sent > 0 && sent != reopenedAt && !fetcher.isPassthrough()) {
                        reopenedAt = sent;
                        fetcher.close();
                        fetcher = new ParallelRangeFetcher(s.url, s.headers, start + sent, len - sent);
                        fetcher.open();
                        continue;
                    }
                    if (n < 0) break;
                    if (n == 0) continue;
                    os.write(buf, 0, n);
                    sent += n;
                    double mbps = fetcher.currentThroughputMbps();
                    if (mbps > 0) s.lastMbps = mbps;
                    s.lastWorkers = fetcher.isPassthrough() ? 1 : fetcher.activeWorkerCount();
                }
            }
        } finally {
            fetcher.close();
            long ms = Math.max(1L, (System.nanoTime() - t0) / 1_000_000L);
            if (sent > 4 * 1024 * 1024) {
                DesktopMain.log(String.format(Locale.ROOT,
                    "Range read %s @%d: %.1f MB in %d ms (%.1f Mbps, workers=%d)",
                    StreamBackend.safeHost(s.url), start, sent / 1048576.0, ms, sent * 8.0 / 1000.0 / ms, s.lastWorkers));
            }
        }
    }

    // ---------------------------------------------------------------- HLS / DASH

    void handleHls(HttpExchange ex) throws IOException {
        try {
            String[] parts = ex.getRequestURI().getRawPath().split("/");
            // ["", "h", sid, b64.ext]
            Session s = parts.length >= 4 ? sessions.get(parts[2]) : null;
            if (s == null) {
                ex.sendResponseHeaders(404, -1);
                return;
            }
            String last = parts[3];
            int dot = last.indexOf('.');
            String target;
            try {
                target = decodeUrl(dot > 0 ? last.substring(0, dot) : last);
            } catch (IllegalArgumentException bad) {
                ex.sendResponseHeaders(400, -1);
                return;
            }
            if (!target.startsWith("https://") && !target.startsWith("http://")) {
                ex.sendResponseHeaders(400, -1);
                return;
            }
            String range = ex.getRequestHeaders().getFirst("Range");
            long[] parsedRange = parseRange(range);
            // mpv asks for "bytes=0-" on every open; that is a whole-resource read (playlists must be rewritten).
            if (range != null && (parsedRange == null || (parsedRange[0] == 0L && parsedRange[1] < 0L))) range = null;
            boolean head = "HEAD".equalsIgnoreCase(ex.getRequestMethod());
            if (range == null && !head && serveSmall(ex, s, target)) return;
            if (range == null && !head && s.segments != null && s.segments.knows(target) && serveSegment(ex, s, target)) return;
            HttpURLConnection conn = open(target, s.headers, range);
            int code = conn.getResponseCode();
            if (code >= 400) {
                DesktopMain.log("HLS upstream HTTP " + code + " for " + StreamBackend.safeHost(target));
                conn.disconnect();
                ex.sendResponseHeaders(code == 404 ? 404 : 502, -1);
                return;
            }
            String finalUrl = conn.getURL().toString();
            String ctype = conn.getContentType() != null ? conn.getContentType().toLowerCase(Locale.ROOT) : "";
            String lowerPath = pathOf(finalUrl);
            boolean looksPlaylist = ctype.contains("mpegurl") || lowerPath.endsWith(".m3u8") || lowerPath.endsWith(".m3u")
                || last.endsWith(".m3u8");
            boolean looksMpd = ctype.contains("dash+xml") || lowerPath.endsWith(".mpd") || last.endsWith(".mpd");
            InputStream in = conn.getInputStream();
            if (range == null && !head) {
                byte[] peek = new byte[PEEK_SIZE];
                int got = readUpTo(in, peek);
                String headText = new String(peek, 0, Math.max(0, got), StandardCharsets.UTF_8).replace("\ufeff", "").stripLeading();
                if (looksPlaylist || headText.startsWith("#EXTM3U")) {
                    byte[] rest = DesktopMain.readAll(in, 32 * 1024 * 1024);
                    byte[] all = new byte[got + rest.length];
                    System.arraycopy(peek, 0, all, 0, got);
                    System.arraycopy(rest, 0, all, got, rest.length);
                    String text = new String(all, StandardCharsets.UTF_8);
                    text = text.replace("\ufeff", "").stripLeading();
                    if (text.startsWith("#EXTM3U")) {
                        byte[] out = rewritePlaylist(text, finalUrl, s).getBytes(StandardCharsets.UTF_8);
                        ex.getResponseHeaders().set("Content-Type", "application/vnd.apple.mpegurl");
                        ex.getResponseHeaders().set("Cache-Control", "no-store");
                        ex.sendResponseHeaders(200, out.length);
                        try (OutputStream os = ex.getResponseBody()) { os.write(out); }
                        conn.disconnect();
                        return;
                    }
                    sendBytes(ex, all, looksMpd ? "application/dash+xml" : ctype);
                    conn.disconnect();
                    return;
                }
                // Media segment from byte 0: strip disguised image prefixes exactly like StripPrefixDataSource.
                int skip = got > 0 ? StreamSniffer.findDisguisedMediaOffset(peek, got) : 0;
                String overrideType = null;
                if (skip > 0) {
                    overrideType = isTsAt(peek, skip, got) ? "video/mp2t" : "video/mp4";
                } else if (ctype.startsWith("image/")) {
                    if (isTsAt(peek, 0, got)) overrideType = "video/mp2t";
                    else if (isFmp4At(peek, 0, got)) overrideType = "video/mp4";
                }
                long upstreamLen = conn.getContentLengthLong();
                long outLen = upstreamLen >= 0 ? Math.max(0L, upstreamLen - skip) : -1L;
                ex.getResponseHeaders().set("Content-Type", overrideType != null ? overrideType
                    : (ctype.isEmpty() ? "application/octet-stream" : ctype));
                ex.sendResponseHeaders(200, outLen > 0 ? outLen : 0);
                try (OutputStream os = ex.getResponseBody()) {
                    if (got > skip) os.write(peek, skip, got - skip);
                    pipe(in, os);
                } finally {
                    conn.disconnect();
                }
                return;
            }
            // Ranged segment (EXT-X-BYTERANGE) or HEAD: relay as-is.
            copyResponseHeaders(conn, ex);
            long len = conn.getContentLengthLong();
            if (head) {
                ex.sendResponseHeaders(code, -1);
                conn.disconnect();
                return;
            }
            ex.sendResponseHeaders(code, len > 0 ? len : 0);
            try (OutputStream os = ex.getResponseBody()) {
                pipe(in, os);
            } finally {
                conn.disconnect();
            }
        } catch (IOException e) {
            DesktopMain.log("HLS proxy: " + e.getClass().getSimpleName() + " " + e.getMessage());
            try { ex.sendResponseHeaders(502, -1); } catch (IOException ignored) {}
        } finally {
            ex.close();
        }
    }

    /** False when this turned out not to be a media segment. */
    private boolean serveSegment(HttpExchange ex, Session s, String target) throws IOException {
        SegmentCache.Fetch f = s.segments.request(target, s.segmentType != null);
        try {
            return serveSegment(ex, s, target, f);
        } finally {
            f.release();
        }
    }

    private boolean serveSegment(HttpExchange ex, Session s, String target, SegmentCache.Fetch f) throws IOException {
        byte[] peek = new byte[PEEK_SIZE];
        String usual = s.segmentType;
        if (usual != null && f.held()) {
            // The player opens this one early and does nothing else until it is answered, so answer before the data comes.
            ex.getResponseHeaders().set("Content-Type", usual);
            ex.sendResponseHeaders(200, 0);
            sendSegment(ex, s, f, 0);
            return true;
        }
        try {
            f.await(PEEK_SIZE);
        } catch (IOException e) {
            DesktopMain.log("Segment failed (" + StreamBackend.safeHost(target) + "): " + e.getMessage());
            ex.sendResponseHeaders("HTTP 404".equals(e.getMessage()) ? 404 : 502, -1);
            return true;
        }
        int got = Math.max(0, f.copy(0, peek));
        if (new String(peek, 0, got, StandardCharsets.UTF_8).replace("\ufeff", "").stripLeading().startsWith("#EXTM3U")) return false;
        String type = f.type().toLowerCase(Locale.ROOT);
        int skip = got > 0 ? StreamSniffer.findDisguisedMediaOffset(peek, got) : 0;
        if (skip > 0) type = isTsAt(peek, skip, got) ? "video/mp2t" : "video/mp4";
        else if (type.startsWith("image/") && isTsAt(peek, 0, got)) type = "video/mp2t";
        else if (type.startsWith("image/") && isFmp4At(peek, 0, got)) type = "video/mp4";
        ex.getResponseHeaders().set("Content-Type", type.isEmpty() ? "application/octet-stream" : type);
        long expected = f.expected();
        ex.sendResponseHeaders(200, expected > skip ? expected - skip : 0);
        s.segmentType = skip == 0 && !type.isEmpty() ? type : null; // only when these segments need no repair
        sendSegment(ex, s, f, skip);
        return true;
    }

    private static void sendSegment(HttpExchange ex, Session s, SegmentCache.Fetch f, int skip) throws IOException {
        long t0 = System.nanoTime();
        byte[] buf = new byte[128 * 1024];
        int at = skip;
        try (OutputStream os = ex.getResponseBody()) {
            while (!f.finished(at)) {
                f.await(at + 1);
                int n = f.copy(at, buf);
                if (n <= 0) continue;
                os.write(buf, 0, n);
                at += n;
            }
        }
        double sec = (System.nanoTime() - t0) / 1e9;
        if (sec > 0.02) s.lastMbps = at * 8 / 1e6 / sec;
    }

    /** Media segments of a playlist with their place in time. Byte-range playlists stay on the plain path. */
    static java.util.List<SegmentCache.Segment> segmentsOf(String text, String playlistUrl) {
        java.util.List<SegmentCache.Segment> out = new java.util.ArrayList<>();
        if (text.contains("#EXT-X-BYTERANGE") || text.contains("#EXT-X-STREAM-INF")) return out;
        double at = 0, length = 0;
        for (String raw : text.split("\r?\n")) {
            String line = raw.trim();
            if (line.startsWith("#EXTINF:")) {
                int comma = line.indexOf(',');
                try {
                    length = Double.parseDouble(line.substring(8, comma > 8 ? comma : line.length()).trim());
                } catch (NumberFormatException e) {
                    length = 6;
                }
            } else if (!line.isEmpty() && !line.startsWith("#")) {
                String abs = resolve(playlistUrl, line);
                if (abs != null) out.add(new SegmentCache.Segment(abs, at, length));
                at += length;
            }
        }
        return out;
    }

    String rewritePlaylist(String text, String playlistUrl, Session s) {
        if (s.segments != null) s.segments.playlist(playlistUrl, segmentsOf(text, playlistUrl));
        String base = "http://127.0.0.1:" + DesktopMain.port + "/h/" + s.id + "/";
        boolean hasMap = text.contains("#EXT-X-MAP");
        StringBuilder out = new StringBuilder(text.length() + 4096);
        boolean nextIsPlaylist = false;
        for (String rawLine : text.split("\r?\n")) {
            String line = rawLine.trim();
            if (line.isEmpty()) {
                out.append('\n');
                continue;
            }
            if (line.startsWith("#")) {
                String upper = line.toUpperCase(Locale.ROOT);
                if (upper.startsWith("#EXT-X-STREAM-INF")) nextIsPlaylist = true;
                String ext = upper.startsWith("#EXT-X-MEDIA") || upper.startsWith("#EXT-X-I-FRAME-STREAM-INF")
                    || upper.startsWith("#EXT-X-RENDITION-REPORT") ? ".m3u8"
                    : upper.startsWith("#EXT-X-MAP") ? ".mp4"
                    : (upper.startsWith("#EXT-X-KEY") || upper.startsWith("#EXT-X-SESSION-KEY")) ? ".key"
                    : null;
                if (ext != null) {
                    Matcher m = URI_ATTR.matcher(line);
                    StringBuffer sb = new StringBuffer();
                    while (m.find()) {
                        String ref = m.group(1);
                        String replacement = ref;
                        if (!ref.startsWith("data:") && !ref.startsWith("skd:")) {
                            String abs = resolve(playlistUrl, ref);
                            if (abs != null) replacement = base + encodeUrl(abs) + ext;
                        }
                        m.appendReplacement(sb, Matcher.quoteReplacement("URI=\"" + replacement + "\""));
                    }
                    m.appendTail(sb);
                    out.append(sb).append('\n');
                } else {
                    out.append(line).append('\n');
                }
                continue;
            }
            String abs = resolve(playlistUrl, line);
            if (abs == null) {
                out.append(line).append('\n');
                nextIsPlaylist = false;
                continue;
            }
            String ext = nextIsPlaylist ? ".m3u8" : segmentExt(abs, hasMap);
            out.append(base).append(encodeUrl(abs)).append(ext).append('\n');
            nextIsPlaylist = false;
        }
        return out.toString();
    }

    private static String segmentExt(String url, boolean hasMap) {
        String p = pathOf(url);
        int dot = p.lastIndexOf('.');
        int slash = p.lastIndexOf('/');
        if (dot > slash && dot >= 0) {
            String e = p.substring(dot + 1);
            switch (e) {
                case "ts": case "m4s": case "mp4": case "m4a": case "m4v": case "aac": case "ac3": case "eac3":
                case "mp3": case "vtt": case "webvtt": case "mkv": case "cmfv": case "cmfa": case "m3u8":
                    return "." + e;
                default:
                    break;
            }
        }
        return hasMap ? ".m4s" : ".ts";
    }

    private static String pathOf(String url) {
        String lower = url.toLowerCase(Locale.ROOT);
        int q = lower.indexOf('?');
        if (q >= 0) lower = lower.substring(0, q);
        int h = lower.indexOf('#');
        if (h >= 0) lower = lower.substring(0, h);
        return lower;
    }

    private static String resolve(String base, String ref) {
        try {
            return new URL(new URL(base), ref).toString();
        } catch (Exception e) {
            return null;
        }
    }

    static boolean isTsAt(byte[] data, int offset, int len) {
        return offset >= 0 && offset + 188 < len && data[offset] == 0x47 && data[offset + 188] == 0x47;
    }

    static boolean isFmp4At(byte[] data, int offset, int len) {
        int i = offset + 4;
        if (offset < 0 || i + 4 > len) return false;
        return (data[i] == 'f' && data[i + 1] == 't' && data[i + 2] == 'y' && data[i + 3] == 'p')
            || (data[i] == 's' && data[i + 1] == 't' && data[i + 2] == 'y' && data[i + 3] == 'p')
            || (data[i] == 'm' && data[i + 1] == 'o' && data[i + 2] == 'o' && data[i + 3] == 'f');
    }

    // ---------------------------------------------------------------- plumbing

    /** Opens an upstream connection following redirects across http/https (ExoPlayer allowCrossProtocolRedirects). */
    static HttpURLConnection open(String url, Map<String, String> headers, String range) throws IOException {
        String current = url;
        for (int hop = 0; hop < 6; hop++) {
            HttpURLConnection conn = (HttpURLConnection) new URL(current).openConnection();
            conn.setInstanceFollowRedirects(false);
            conn.setConnectTimeout(CONNECT_TIMEOUT_MS);
            conn.setReadTimeout(READ_TIMEOUT_MS);
            boolean hasUa = false;
            if (headers != null) {
                for (Map.Entry<String, String> e : headers.entrySet()) {
                    if ("range".equalsIgnoreCase(e.getKey())) continue;
                    conn.setRequestProperty(e.getKey(), e.getValue());
                    if ("user-agent".equalsIgnoreCase(e.getKey())) hasUa = true;
                }
            }
            if (!hasUa) conn.setRequestProperty("User-Agent", StreamBackend.BROWSER_UA);
            if (range != null) conn.setRequestProperty("Range", range);
            int code = conn.getResponseCode();
            if (code >= 300 && code < 400 && code != 304) {
                String loc = conn.getHeaderField("Location");
                conn.disconnect();
                if (loc == null || loc.isEmpty()) throw new IOException("Redirect without Location");
                current = new URL(new URL(current), loc).toString();
                continue;
            }
            return conn;
        }
        throw new IOException("Too many redirects");
    }

    private void servePassthrough(HttpExchange ex, String url, Map<String, String> headers, String range,
                                  boolean head, String fallbackType) throws IOException {
        HttpURLConnection conn;
        try {
            conn = open(url, headers, range);
        } catch (IOException e) {
            ex.sendResponseHeaders(502, -1);
            return;
        }
        int code = conn.getResponseCode();
        if (code >= 400) {
            DesktopMain.log("Upstream HTTP " + code + " for " + StreamBackend.safeHost(url));
            conn.disconnect();
            ex.sendResponseHeaders(502, -1);
            return;
        }
        copyResponseHeaders(conn, ex);
        if (ex.getResponseHeaders().getFirst("Content-Type") == null) {
            ex.getResponseHeaders().set("Content-Type", fallbackType);
        }
        long len = conn.getContentLengthLong();
        if (head) {
            ex.sendResponseHeaders(code, -1);
            conn.disconnect();
            return;
        }
        ex.sendResponseHeaders(code, len > 0 ? len : 0);
        try (InputStream in = conn.getInputStream(); OutputStream os = ex.getResponseBody()) {
            pipe(in, os);
        } finally {
            conn.disconnect();
        }
    }

    private static void copyResponseHeaders(HttpURLConnection conn, HttpExchange ex) {
        for (String h : new String[]{"Content-Type", "Content-Range", "Accept-Ranges", "Content-Length"}) {
            String v = conn.getHeaderField(h);
            if (v != null && !"Content-Length".equals(h)) ex.getResponseHeaders().set(h, v);
        }
    }

    private static void sendBytes(HttpExchange ex, byte[] body, String type) throws IOException {
        ex.getResponseHeaders().set("Content-Type", type == null || type.isEmpty() ? "application/octet-stream" : type);
        ex.sendResponseHeaders(200, body.length == 0 ? -1 : body.length);
        if (body.length > 0) {
            try (OutputStream os = ex.getResponseBody()) { os.write(body); }
        }
    }

    private static int readUpTo(InputStream in, byte[] buf) throws IOException {
        int total = 0;
        while (total < buf.length) {
            int n = in.read(buf, total, buf.length - total);
            if (n < 0) break;
            total += n;
        }
        return total;
    }

    private static void pipe(InputStream in, OutputStream os) throws IOException {
        byte[] buf = new byte[128 * 1024];
        int n;
        while ((n = in.read(buf)) >= 0) {
            if (n > 0) os.write(buf, 0, n);
        }
    }

    /** Parses "bytes=S-" / "bytes=S-E". Returns {start, end(-1 if open)} or null. */
    static long[] parseRange(String header) {
        if (header == null) return null;
        String h = header.trim().toLowerCase(Locale.ROOT);
        if (!h.startsWith("bytes=")) return null;
        String spec = h.substring(6);
        int comma = spec.indexOf(',');
        if (comma >= 0) spec = spec.substring(0, comma);
        int dash = spec.indexOf('-');
        if (dash <= 0) return null;
        try {
            long start = Long.parseLong(spec.substring(0, dash).trim());
            String endText = spec.substring(dash + 1).trim();
            long end = endText.isEmpty() ? -1L : Long.parseLong(endText);
            if (start < 0 || (end >= 0 && end < start)) return null;
            return new long[]{start, end};
        } catch (NumberFormatException e) {
            return null;
        }
    }
}
