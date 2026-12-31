import java.io.*; import java.net.*; import java.nio.file.*; import java.util.concurrent.atomic.*;
/** A file server with the habits of real ones. Args: folder, port, Mbps per connection (0 = no limit), most connections (0 = any), freeze every n-th request (0 = never). */
class RangeServer {
  public static void main(String[] a) throws Exception {
    Path dir = Path.of(a[0]); double mbps = Double.parseDouble(a[2]); int most = Integer.parseInt(a[3]), freeze = Integer.parseInt(a[4]);
    var open = new AtomicInteger(); var requests = new AtomicInteger();
    try (var server = new ServerSocket(Integer.parseInt(a[1]), 256)) {
      while (true) { Socket s = server.accept(); Thread t = new Thread(() -> {
        int now = open.incrementAndGet();
        try (s; var in = new BufferedReader(new InputStreamReader(s.getInputStream(), "ISO-8859-1")); var out = s.getOutputStream()) {
          s.setTcpNoDelay(true); s.setSoTimeout(60000); s.setSendBufferSize(512 * 1024); String line;
          while ((line = in.readLine()) != null) {
            String path = URLDecoder.decode(line.split(" ")[1], "UTF-8"), range = null; boolean head = line.startsWith("HEAD");
            while (!(line = in.readLine()).isEmpty()) if (line.toLowerCase().startsWith("range:")) range = line.substring(line.indexOf('=') + 1).trim();
            if (most > 0 && now > most) { out.write("HTTP/1.1 429 Too Many Requests\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".getBytes()); return; }
            Path p = dir.resolve(path.substring(1)).normalize();
            if (!p.startsWith(dir) || !Files.exists(p)) { out.write("HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n".getBytes()); continue; }
            long size = Files.size(p), from = 0, to = size - 1;
            if (range != null) { String[] r = range.split("-", 2); if (r[0].isEmpty()) from = size - Long.parseLong(r[1]); else { from = Long.parseLong(r[0]); if (!r[1].isEmpty()) to = Math.min(to, Long.parseLong(r[1])); } }
            String type = path.endsWith(".m3u8") ? "application/vnd.apple.mpegurl" : path.endsWith(".ts") ? "video/mp2t" : path.endsWith(".mp4") ? "video/mp4" : "video/x-matroska";
            out.write(((range != null ? "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes " + from + "-" + to + "/" + size + "\r\n" : "HTTP/1.1 200 OK\r\n")
              + "Content-Type: " + type + "\r\nAccept-Ranges: bytes\r\nContent-Length: " + (to - from + 1) + "\r\n\r\n").getBytes());
            if (head) continue;
            boolean hang = freeze > 0 && requests.incrementAndGet() % freeze == 0; long began = System.nanoTime(), sent = 0; byte[] b = new byte[16384];
            try (var f = new RandomAccessFile(p.toFile(), "r")) { f.seek(from);
              for (long left = to - from + 1; left > 0;) { int n = f.read(b, 0, (int) Math.min(b.length, left)); out.write(b, 0, n); left -= n; sent += n;
                if (hang && sent >= 65536) { Thread.sleep(20000); return; }
                if (mbps > 0) { long due = began + (long) (sent * 8000 / mbps), wait = due - System.nanoTime(); if (wait > 0) Thread.sleep(wait / 1000000, (int) (wait % 1000000)); } } }
          }
        } catch (Exception gone) {} finally { open.decrementAndGet(); } }); t.setDaemon(true); t.start(); }
    } } }
