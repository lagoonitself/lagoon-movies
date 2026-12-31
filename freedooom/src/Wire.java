package com.freedooom.tv;

import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;

/**
 * One persistent HTTP/1.1 connection for byte ranges. HttpURLConnection keeps only five idle connections per host and
 * cannot open one ahead of time, so with 20 workers most requests paid for a new TCP and TLS handshake.
 */
final class Wire implements Closeable {
    static final String USER_AGENT =
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36";
    /** A lost first packet is common on a busy server, and the system would only try again after a full second. */
    private static final int[] CONNECT_TIMEOUTS_MS = { 1200, 2000, 4000 };

    final String host;
    final int port;
    final boolean tls;
    private final Socket socket, raw;
    private final InputStream in;
    private final OutputStream out;
    private final byte[] buf = new byte[16 * 1024];
    private int bufPos, bufEnd;
    private long bodyLeft;
    private boolean keepAlive = true;
    private volatile boolean closed;
    private long checkedNs = System.nanoTime();

    int status;
    Map<String, String> headers = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);

    private Wire(String host, int port, boolean tls, Socket socket, Socket raw) throws IOException {
        this.host = host;
        this.port = port;
        this.tls = tls;
        this.socket = socket;
        this.raw = raw;
        this.in = socket.getInputStream();
        this.out = socket.getOutputStream();
    }

    static int portOf(URL url) {
        return url.getPort() > 0 ? url.getPort() : url.getDefaultPort();
    }

    /** {@code spread} picks among the addresses of one family, so workers do not all sit on one edge server. */
    static Wire connect(URL url, int readTimeoutMs, int spread) throws IOException {
        String host = url.getHost();
        boolean tls = "https".equalsIgnoreCase(url.getProtocol());
        int port = portOf(url);
        InetAddress[] all = InetAddress.getAllByName(host);
        int family = 0;
        while (family < all.length && all[family].getClass() == all[0].getClass()) family++;
        IOException last = null;
        for (int i = 0; i < Math.max(CONNECT_TIMEOUTS_MS.length, Math.min(4, all.length)); i++) {
            InetAddress address = i < family || i >= all.length ? all[(i + spread) % family] : all[i];
            Socket raw = new Socket();
            try {
                raw.setTcpNoDelay(true);
                raw.connect(new InetSocketAddress(address, port), CONNECT_TIMEOUTS_MS[Math.min(i, CONNECT_TIMEOUTS_MS.length - 1)]);
                raw.setSoTimeout(Math.min(readTimeoutMs, 3000)); // for the handshake
                Socket socket = raw;
                if (tls) {
                    SSLSocket secure = (SSLSocket) ((SSLSocketFactory) SSLSocketFactory.getDefault())
                        .createSocket(raw, host, port, true);
                    SSLParameters params = secure.getSSLParameters();
                    params.setEndpointIdentificationAlgorithm("HTTPS"); // a raw SSLSocket does not check the host name
                    secure.setSSLParameters(params);
                    secure.startHandshake();
                    socket = secure;
                }
                raw.setSoTimeout(readTimeoutMs);
                return new Wire(host, port, tls, socket, raw);
            } catch (IOException e) {
                last = e;
                try { raw.close(); } catch (IOException ignored) {}
                if (e instanceof javax.net.ssl.SSLException) break; // asking again will not change a certificate
                if (e instanceof java.net.ConnectException && i + 1 >= all.length) { // refused: it needs a moment
                    try {
                        Thread.sleep(120L * (i + 1));
                    } catch (InterruptedException stop) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
            }
        }
        throw last != null ? last : new IOException("No address for " + host);
    }

    boolean serves(URL url) {
        return !closed && keepAlive && bodyLeft == 0L && host.equalsIgnoreCase(url.getHost()) && port == portOf(url)
            && tls == "https".equalsIgnoreCase(url.getProtocol());
    }

    void timeout(int ms) throws IOException {
        socket.setSoTimeout(ms);
    }

    /** Sends a GET for bytes from..to (inclusive; to &lt; 0 means open-ended) and reads the response head. */
    void get(URL url, Map<String, String> extra, long from, long to) throws IOException {
        String file = url.getFile().isEmpty() ? "/" : url.getFile();
        StringBuilder req = new StringBuilder(512).append("GET ").append(file.replace(" ", "%20")).append(" HTTP/1.1\r\nHost: ")
            .append(host);
        if (port != (tls ? 443 : 80)) req.append(':').append(port);
        req.append("\r\n");
        boolean agent = false;
        if (extra != null) {
            for (Map.Entry<String, String> h : extra.entrySet()) {
                String k = h.getKey(), v = h.getValue();
                if (k == null || v == null || v.isEmpty() || (k + v).indexOf('\n') >= 0 || (k + v).indexOf('\r') >= 0) continue;
                String lower = k.toLowerCase(Locale.ROOT);
                if (lower.equals("range") || lower.equals("host") || lower.equals("connection")
                    || lower.equals("accept-encoding") || lower.equals("content-length")) continue;
                if (lower.equals("user-agent")) agent = true;
                req.append(k).append(": ").append(v).append("\r\n");
            }
        }
        if (!agent) req.append("User-Agent: ").append(USER_AGENT).append("\r\n");
        if (from > 0 || to >= 0) req.append("Range: bytes=").append(from).append('-').append(to >= 0 ? String.valueOf(to) : "").append("\r\n");
        req.append("Accept: */*\r\nAccept-Encoding: identity\r\nConnection: keep-alive\r\n\r\n");
        out.write(req.toString().getBytes(StandardCharsets.UTF_8));
        out.flush();

        String line = readLine();
        String[] parts = line.split(" ", 3);
        if (parts.length < 2 || !parts[0].startsWith("HTTP/1.")) throw new IOException("Not HTTP/1.1: " + line);
        try {
            status = Integer.parseInt(parts[1].trim());
        } catch (NumberFormatException e) {
            throw new IOException("Bad status line: " + line);
        }
        headers = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        while (!(line = readLine()).isEmpty()) {
            int colon = line.indexOf(':');
            if (colon > 0) headers.put(line.substring(0, colon).trim(), line.substring(colon + 1).trim());
        }
        String connection = headers.getOrDefault("Connection", "");
        keepAlive = !connection.equalsIgnoreCase("close") && (parts[0].equals("HTTP/1.1") || connection.equalsIgnoreCase("keep-alive"));
        String length = headers.get("Content-Length");
        if (headers.containsKey("Transfer-Encoding") || length == null) {
            bodyLeft = Long.MAX_VALUE; // unknown framing: fine for reading a status, never reused
            keepAlive = false;
        } else {
            try {
                bodyLeft = Long.parseLong(length);
            } catch (NumberFormatException e) {
                throw new IOException("Bad Content-Length " + length);
            }
        }
        if (status == 204 || status == 304) bodyLeft = 0L;
    }

    /** Total size from Content-Range, or -1. */
    long total() {
        return ParallelRangeFetcher.parseContentRangeTotal(headers.get("Content-Range"));
    }

    /** First byte of the returned range, or -1. */
    long rangeStart() {
        String range = headers.get("Content-Range");
        if (range == null) return -1L;
        int space = range.indexOf(' '), dash = range.indexOf('-');
        try {
            return dash > space ? Long.parseLong(range.substring(space + 1, dash).trim()) : -1L;
        } catch (NumberFormatException e) {
            return -1L;
        }
    }

    int read(byte[] target, int offset, int length) throws IOException {
        if (bodyLeft <= 0L) return -1;
        int want = (int) Math.min(length, bodyLeft);
        int n;
        if (bufPos < bufEnd) {
            n = Math.min(want, bufEnd - bufPos);
            System.arraycopy(buf, bufPos, target, offset, n);
            bufPos += n;
        } else {
            n = in.read(target, offset, want);
            if (n < 0) {
                keepAlive = false;
                throw new IOException("Connection closed with " + bodyLeft + " bytes left");
            }
        }
        bodyLeft -= n;
        return n;
    }

    /** Reads off a small leftover body so the connection can be reused; closes it when that is not worth it. */
    void finish() {
        if (closed || bodyLeft == 0L) return;
        if (keepAlive && bodyLeft <= 32 * 1024) {
            byte[] trash = new byte[8192];
            try {
                while (bodyLeft > 0L) read(trash, 0, trash.length);
                return;
            } catch (IOException ignored) {}
        }
        close();
    }

    private String readLine() throws IOException {
        StringBuilder line = new StringBuilder(96);
        while (true) {
            if (bufPos >= bufEnd) {
                int n = in.read(buf, 0, buf.length);
                if (n < 0) throw new IOException("Connection closed before a response");
                bufPos = 0;
                bufEnd = n;
            }
            char c = (char) (buf[bufPos++] & 0xFF);
            if (c == '\n') return line.toString();
            if (c != '\r') line.append(c);
            if (line.length() > 32 * 1024) throw new IOException("Header line too long");
        }
    }

    boolean isClosed() {
        return closed;
    }

    private double flight; // bytes this connection carries per round trip, as last seen
    private long deliveredNs;

    /** Records how a response went. A server starts slowly after a pause, so this only holds for a moment. */
    void delivered(long bytes, long tookNs, long roundTripNs) {
        deliveredNs = System.nanoTime();
        double trips = Math.max(1.0, tookNs / (double) Math.max(1_000_000L, roundTripNs) + 0.5);
        flight = bytes / trips;
    }

    /** What can be asked of this connection and still arrive at once; 0 when it is cold. */
    int warmBytes() {
        if (System.nanoTime() - deliveredNs > 400_000_000L) return 0;
        // A response that came in one burst did not find the limit, so ask for twice as much next time.
        return (int) Math.min(768 * 1024, flight * 2) / (64 * 1024) * (64 * 1024);
    }

    /** Whether the server hung up while this connection was idle. Call only between responses. */
    boolean stale() {
        if (closed) return true;
        if (status == 0 || bodyLeft != 0L || bufPos < bufEnd) return false; // before the first response TLS tickets may wait
        try {
            // Nothing should arrive between responses, except a goodbye.
            if (raw.getInputStream().available() > 0) return true;
            if (tls || System.nanoTime() - checkedNs < 1_000_000_000L) return false;
            checkedNs = System.nanoTime();
            int normal = raw.getSoTimeout();
            raw.setSoTimeout(1);
            try {
                in.read();
                return true; // end of stream, or bytes nobody asked for
            } catch (java.net.SocketTimeoutException alive) {
                raw.setSoTimeout(normal);
                return false;
            }
        } catch (IOException e) {
            return true;
        }
    }

    /** Safe from any thread; a blocked read in the owner fails at once. */
    @Override public void close() {
        if (closed) return;
        closed = true;
        try { socket.close(); } catch (IOException ignored) {}
    }
}
