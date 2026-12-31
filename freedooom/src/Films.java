package com.freedooom.tv;

import android.app.ActivityManager;
import android.content.Context;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/** The streaming engine, sized for this device. Films stay in memory: constant writing would wear out a TV's storage. */
final class Films {
    private static volatile TurboCache cache;

    private Films() {}

    static TurboCache get() {
        TurboCache c = cache;
        if (c == null) {
            synchronized (Films.class) {
                c = cache;
                if (c == null) c = cache = create(174);
            }
        }
        return c;
    }

    /** Call before the first film. The player's own buffer takes 48 to 80 MB of the same heap. */
    static void init(Context context) {
        if (cache != null) return;
        ActivityManager am = (ActivityManager) context.getSystemService(Context.ACTIVITY_SERVICE);
        int heapMb = am == null ? 174 : am.getLargeMemoryClass();
        synchronized (Films.class) {
            if (cache == null) cache = create(heapMb);
        }
    }

    private static final ExecutorService OPENERS = Executors.newFixedThreadPool(4, r -> {
        Thread t = new Thread(r, "lagoon-hls-open");
        t.setDaemon(true);
        return t;
    });

    /** Walks the player's way to the first picture, so that its own requests find open connections and an awake server. */
    static void openHls(String url, Map<String, String> headers) {
        OPENERS.execute(() -> {
            String[] main = text(url, headers);
            if (main == null) return;
            if (!main[0].contains("#EXT-X-STREAM-INF")) {
                touchFirst(main, headers);
                return;
            }
            for (String ref : HlsMaster.parse(main[0]).likely) {
                OPENERS.execute(() -> {
                    String[] list = text(resolve(main[1], ref), headers);
                    if (list != null) touchFirst(list, headers);
                });
            }
        });
    }

    private static void touchFirst(String[] list, Map<String, String> headers) {
        for (String line : list[0].split("\r?\n")) {
            if (line.trim().isEmpty() || line.startsWith("#")) continue;
            HttpURLConnection c = null;
            try {
                c = open(resolve(list[1], line.trim()), headers);
                c.setRequestProperty("Range", "bytes=0-1023");
                if (c.getResponseCode() == 206) drain(c); // keeps the connection for the player
                else c.disconnect();
            } catch (IOException | RuntimeException e) {
                if (c != null) c.disconnect();
            }
            return;
        }
    }

    /** {text, final address} of a playlist, or null. */
    private static String[] text(String url, Map<String, String> headers) {
        HttpURLConnection c = null;
        try {
            c = open(url, headers);
            if (c.getResponseCode() == 200) return new String[] { drain(c), c.getURL().toString() };
        } catch (IOException | RuntimeException e) {
            // Only a head start. The player tries on its own.
        }
        if (c != null) c.disconnect();
        return null;
    }

    private static String drain(HttpURLConnection c) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (InputStream in = c.getInputStream()) {
            byte[] b = new byte[16 * 1024];
            for (int n; (n = in.read(b)) >= 0;) {
                out.write(b, 0, n);
                if (out.size() > 4 * 1024 * 1024) throw new IOException("Too large");
            }
        }
        return out.toString("UTF-8");
    }

    private static HttpURLConnection open(String url, Map<String, String> headers) throws IOException {
        HttpURLConnection c = (HttpURLConnection) new URL(url).openConnection();
        c.setConnectTimeout(7000);
        c.setReadTimeout(12000);
        if (headers != null) for (Map.Entry<String, String> h : headers.entrySet()) c.setRequestProperty(h.getKey(), h.getValue());
        c.setRequestProperty("Accept-Encoding", "identity");
        return c;
    }

    private static String resolve(String base, String ref) {
        try {
            return new URL(new URL(base), ref).toString();
        } catch (IOException e) {
            return ref;
        }
    }

    private static TurboCache create(int heapMb) {
        boolean small = heapMb < 384;
        TurboFile.Tuning t = new TurboFile.Tuning();
        t.keep = 1;
        t.tlsOnly = true;
        t.bulk = small ? 8 : 12;
        t.urgent = small ? 6 : 8;
        t.maxPiece = 2 * TurboFile.SLAB;
        TurboCache.setLogger(m -> Log.i("Freedooom", m));
        return new TurboCache(null, 0L, small ? 36 : 72, t);
    }
}
