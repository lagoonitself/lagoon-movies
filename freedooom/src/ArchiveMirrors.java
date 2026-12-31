package com.freedooom.tv;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** The Internet Archive keeps each item on two servers and publishes both. Using both is how it is meant to scale. */
final class ArchiveMirrors {
    private static final Pattern ITEM = Pattern.compile(
        "https?://(?:[a-z0-9.-]+\\.)?archive\\.org/(?:download/|\\d+/items/)([^/?#]+)/([^?#]+)", Pattern.CASE_INSENSITIVE);

    private ArchiveMirrors() {}

    static List<String> find(String url) {
        List<String> out = new ArrayList<>();
        Matcher m = ITEM.matcher(url == null ? "" : url);
        if (!m.matches()) return out;
        try {
            Map<String, Object> meta = MiniJson.asObject(MiniJson.parse(
                StreamBackend.httpGet("https://archive.org/metadata/" + m.group(1), null, 4000, 8000, 8 * 1024 * 1024)));
            if (meta == null) return out;
            add(out, MiniJson.str(meta, "d1"), MiniJson.str(meta, "dir"), m.group(2));
            add(out, MiniJson.str(meta, "d2"), MiniJson.str(meta, "dir"), m.group(2));
            Map<String, Object> alternate = MiniJson.asObject(meta.get("alternate_locations"));
            List<Object> servers = alternate == null ? null : MiniJson.asArray(alternate.get("workable"));
            if (servers != null) for (Object o : servers) {
                Map<String, Object> s = MiniJson.asObject(o);
                if (s != null) add(out, MiniJson.str(s, "server"), MiniJson.str(s, "dir"), m.group(2));
            }
        } catch (Exception ignored) {
            // One server is enough to play.
        }
        return out;
    }

    private static void add(List<String> out, String server, String dir, String file) {
        if (server == null || !server.toLowerCase(java.util.Locale.ROOT).endsWith(".archive.org") || dir == null || !dir.startsWith("/")) return;
        String url = "https://" + server + dir + "/" + file;
        if (!out.contains(url)) out.add(url);
    }
}
