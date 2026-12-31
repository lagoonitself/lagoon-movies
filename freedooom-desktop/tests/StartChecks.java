package com.freedooom.tv;

import com.sun.net.httpserver.HttpServer;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

/** Opening an HLS film from a server that is far away, on this machine only. Run with -ea. */
public class StartChecks {
    private static final int FAR_MS = 150;
    private static final byte[] PIECE = new byte[600 * 1024];
    private static final Map<String, AtomicInteger> ASKED = new ConcurrentHashMap<>();

    private static byte[] get(String url, int code) throws Exception {
        var c = (HttpURLConnection) URI.create(url).toURL().openConnection();
        c.setReadTimeout(15000);
        assert c.getResponseCode() == code : url + " " + c.getResponseCode();
        if (code != 200) return new byte[0];
        try (var in = c.getInputStream()) { return in.readAllBytes(); }
    }

    private static List<String> addresses(byte[] playlist) {
        var out = new ArrayList<String>();
        for (String line : new String(playlist, StandardCharsets.UTF_8).split("\n")) {
            int i = line.indexOf("http://"), quote = line.indexOf('"', Math.max(0, i));
            if (i >= 0) out.add(line.substring(i, quote > i ? quote : line.length()).trim());
        }
        return out;
    }

    /** Asks for things in the order ffmpeg does: every playlist, then two pieces of each. */
    private static long open(String main) throws Exception {
        long at = System.currentTimeMillis();
        var lists = new ArrayList<List<String>>();
        for (String list : addresses(get(main, 200))) lists.add(addresses(get(list, 200)));
        for (List<String> list : lists) {
            assert new String(get(list.get(0), 200), StandardCharsets.UTF_8).equals("key") : "First comes the key";
            for (int i = 1; i <= 2; i++) assert Arrays.equals(get(list.get(i), 200), PIECE);
        }
        return System.currentTimeMillis() - at;
    }

    public static void main(String[] args) throws Exception {
        new Random(4).nextBytes(PIECE);
        PIECE[0] = 0x47;
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 64);
        server.setExecutor(Executors.newCachedThreadPool(r -> { var t = new Thread(r); t.setDaemon(true); return t; }));
        var proxy = new StreamProxy();
        server.createContext("/h/", proxy::handleHls);
        server.createContext("/film/", ex -> {
            String path = ex.getRequestURI().getPath(), name = path.substring(path.lastIndexOf('/') + 1);
            int count = ASKED.computeIfAbsent(path, k -> new AtomicInteger()).incrementAndGet();
            try { Thread.sleep(FAR_MS); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
            byte[] out;
            if (name.equals("main.m3u8")) {
                var s = new StringBuilder("#EXTM3U\n");
                for (int i = 0; i < 4; i++) s.append("#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"a\",NAME=\"").append(i).append("\",URI=\"sound").append(i).append(".m3u8\"\n");
                for (int i = 1; i < 4; i++) s.append("#EXT-X-STREAM-INF:BANDWIDTH=").append(i).append("000000,AUDIO=\"a\"\npicture").append(i).append(".m3u8\n");
                out = s.toString().getBytes(StandardCharsets.UTF_8);
            } else if (name.equals("live.m3u8")) {
                out = ("#EXTM3U\n#EXT-X-MEDIA-SEQUENCE:" + count + "\n#EXTINF:5,\nlive" + count + ".ts\n").getBytes(StandardCharsets.UTF_8);
            } else if (path.contains("/broken/") && name.equals("sound2.m3u8")) {
                ex.sendResponseHeaders(503, -1);
                ex.close();
                return;
            } else if (name.endsWith(".m3u8")) {
                String s = "#EXTM3U\n#EXT-X-KEY:METHOD=AES-128,URI=\"" + name + ".key\"\n";
                for (int i = 0; i < 9; i++) s += "#EXTINF:5,\n" + name + "." + i + ".ts\n";
                out = (s + "#EXT-X-ENDLIST\n").getBytes(StandardCharsets.UTF_8);
            } else {
                out = name.endsWith(".key") ? "key".getBytes(StandardCharsets.UTF_8) : PIECE;
            }
            ex.sendResponseHeaders(200, out.length);
            try (var o = ex.getResponseBody()) { o.write(out); } catch (java.io.IOException gone) { /* the proxy looked at enough */ }
        });
        server.start();
        DesktopMain.port = server.getAddress().getPort();
        String base = "http://127.0.0.1:" + DesktopMain.port + "/film/";
        try {
            // 29 requests, one after another: 4.4 s at this distance.
            long cold = open(proxy.register(base + "cold/main.m3u8", Map.of(), true, false));
            assert cold < 2000 : "Opening took " + cold + " ms";

            String warm = base + "warm/main.m3u8";
            assert !proxy.openable(warm, true, 0);
            proxy.prepareHls(warm, Map.of(), 0);
            for (int i = 0; i < 100 && !proxy.openable(warm, true, 0); i++) Thread.sleep(50);
            assert proxy.openable(warm, true, 0) && proxy.preparing(warm, true);
            String url = proxy.register(warm, Map.of(), true, false);
            long ready = open(url);
            assert ready < 900 : "A prepared film took " + ready + " ms";
            assert ASKED.get("/film/warm/main.m3u8").get() == 1 : "Prepared for nothing";
            proxy.opened(StreamProxy.sidOf(url));

            // One rendition fails: not a stream to change to, but the player still gets everything else.
            String broken = base + "broken/main.m3u8";
            proxy.prepareHls(broken, Map.of(), 0);
            Thread.sleep(FAR_MS * 8);
            assert !proxy.openable(broken, true, 0) && !proxy.preparing(broken, true);
            int failed = 0;
            for (String list : addresses(get(proxy.register(broken, Map.of(), true, false), 200))) {
                var c = (HttpURLConnection) URI.create(list).toURL().openConnection();
                if (c.getResponseCode() != 200) failed++;
                else assert Arrays.equals(get(addresses(c.getInputStream().readAllBytes()).get(1), 200), PIECE);
            }
            assert failed == 1 : failed;

            // A live playlist changes: only its first answer may come from memory.
            String live = proxy.register(base + "live.m3u8", Map.of(), true, false);
            byte[] one = get(live, 200), two = get(live, 200);
            assert !Arrays.equals(one, two) : "The live playlist stood still";

            // Films that were prepared and never opened make room for newer ones.
            for (int i = 0; i < 5; i++) proxy.prepareHls(base + "many" + i + "/main.m3u8", Map.of(), 0);
            assert !proxy.preparing(base + "many0/main.m3u8", true) && proxy.preparing(base + "many4/main.m3u8", true);
            proxy.dropPrepared();
            assert !proxy.preparing(base + "many4/main.m3u8", true);

            var m = HlsMaster.parse("#EXTM3U\r\n#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"lo\",URI=\"lo.m3u8\"\r\n"
                + "#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"hi\",URI=\"hi,1.m3u8\"\r\n#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"hi\",DEFAULT=YES,URI=\"hi2.m3u8\"\r\n"
                + "#EXT-X-MEDIA:TYPE=SUBTITLES,GROUP-ID=\"s\",URI=\"en.m3u8\"\r\n#EXT-X-I-FRAME-STREAM-INF:BANDWIDTH=9,URI=\"i.m3u8\"\r\n"
                + "#EXT-X-STREAM-INF:AVERAGE-BANDWIDTH=9,BANDWIDTH=5,AUDIO=\"hi\"\r\nbig.m3u8\r\n#EXT-X-STREAM-INF:BANDWIDTH=2,AUDIO=\"lo\"\r\nsmall.m3u8\r\n");
            assert m.all.equals(java.util.Set.of("lo.m3u8", "hi,1.m3u8", "hi2.m3u8", "en.m3u8", "big.m3u8", "small.m3u8")) : m.all;
            assert m.likely.equals(java.util.Set.of("big.m3u8", "hi2.m3u8")) : m.likely;
            System.out.println("HLS opening passed: " + cold + " ms cold, " + ready + " ms prepared");
        } finally {
            server.stop(0);
        }
        System.exit(0);
    }
}
