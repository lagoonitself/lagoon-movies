package com.freedooom.tv;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** The renditions a main HLS playlist lists, and which of them will probably play. */
final class HlsMaster {
    private static final Pattern ATTR = Pattern.compile("([A-Z0-9-]+)=(\"[^\"]*\"|[^,]*)");

    /** Every rendition's playlist, as written, in the order of the file. */
    final Set<String> all = new LinkedHashSet<>();
    /** The largest picture and the sound that belongs to it. */
    final Set<String> likely = new LinkedHashSet<>();

    static HlsMaster parse(String text) {
        HlsMaster out = new HlsMaster();
        List<String[]> audio = new ArrayList<>(); // group, address, default
        String info = null, bestUri = null, bestAudio = "";
        long best = -1;
        for (String raw : text.split("\r?\n")) {
            String line = raw.trim();
            if (line.startsWith("#EXT-X-MEDIA:")) {
                String uri = attr(line, "URI");
                if (uri.isEmpty()) continue;
                out.all.add(uri);
                if ("AUDIO".equals(attr(line, "TYPE"))) audio.add(new String[] { attr(line, "GROUP-ID"), uri, attr(line, "DEFAULT").toUpperCase(Locale.ROOT) });
            } else if (line.startsWith("#EXT-X-STREAM-INF:")) {
                info = line;
            } else if (!line.isEmpty() && !line.startsWith("#") && info != null) {
                out.all.add(line);
                long rate = number(attr(info, "BANDWIDTH"));
                if (rate > best) {
                    best = rate;
                    bestUri = line;
                    bestAudio = attr(info, "AUDIO");
                }
                info = null;
            }
        }
        if (bestUri != null) out.likely.add(bestUri);
        String sound = null;
        for (String[] a : audio) if (a[0].equals(bestAudio) && (sound == null || "YES".equals(a[2]))) sound = a[1];
        if (sound != null) out.likely.add(sound);
        return out;
    }

    private static String attr(String line, String name) {
        Matcher m = ATTR.matcher(line.substring(line.indexOf(':') + 1));
        while (m.find()) {
            if (!m.group(1).equals(name)) continue;
            String v = m.group(2);
            return v.startsWith("\"") ? v.substring(1, v.length() - 1) : v;
        }
        return "";
    }

    private static long number(String s) {
        try {
            return Long.parseLong(s.trim());
        } catch (NumberFormatException e) {
            return 0;
        }
    }
}
