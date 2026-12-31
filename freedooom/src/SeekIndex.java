package com.freedooom.tv;

import java.io.IOException;
import java.util.Arrays;

/** Where in the file each moment of the film starts, read from the container's own seek table. */
final class SeekIndex {
    private final double[] times;
    private final long[] offsets;
    final double durationSec;

    private SeekIndex(double[] times, long[] offsets, double durationSec) {
        this.times = times;
        this.offsets = offsets;
        this.durationSec = durationSec;
    }

    int size() {
        return times.length;
    }

    /** Byte offset of the last keyframe at or before this time. */
    long offsetFor(double seconds) {
        int i = Arrays.binarySearch(times, seconds);
        if (i < 0) i = Math.max(0, -i - 2);
        return offsets[i];
    }

    /** Returns null when the file has no usable table; the caller then estimates from the average bitrate. */
    static SeekIndex read(TurboFile file) throws IOException {
        long length = file.length();
        byte[] head = bytes(file, 0L, (int) Math.min(length, 256 * 1024));
        if (head.length < 64) return null;
        if (u32(head, 0) == 0x1A45DFA3L) return matroska(file, head, length);
        String type = new String(head, 4, 4, java.nio.charset.StandardCharsets.ISO_8859_1);
        if (type.equals("ftyp") || type.equals("moov") || type.equals("free")) return mp4(file, length);
        return null;
    }

    private static byte[] bytes(TurboFile file, long at, int size) throws IOException {
        byte[] out = new byte[(int) Math.max(0, Math.min(size, file.length() - at))];
        file.hintRange(at, out.length);
        try (TurboFile.Reader r = file.peek(at)) {
            for (int got = 0; got < out.length;) {
                int n = r.read(out, got, out.length - got);
                if (n < 0) return Arrays.copyOf(out, got);
                got += n;
            }
        }
        return out;
    }

    private static long u32(byte[] b, int i) {
        return (b[i] & 0xFFL) << 24 | (b[i + 1] & 0xFFL) << 16 | (b[i + 2] & 0xFFL) << 8 | b[i + 3] & 0xFFL;
    }

    private static long u64(byte[] b, int i) {
        return u32(b, i) << 32 | u32(b, i + 4);
    }

    // ------------------------------------------------------------------------------------------------ Matroska

    /** {id, size (-1 unknown), start of body}, or null at the end of the buffer. */
    private static long[] element(byte[] b, int at, int end) {
        if (at >= end) return null;
        int first = b[at] & 0xFF, idLength = Integer.numberOfLeadingZeros(first) - 23;
        if (first == 0 || idLength > 4 || at + idLength >= end) return null;
        long id = 0;
        for (int i = 0; i < idLength; i++) id = id << 8 | b[at + i] & 0xFF;
        int p = at + idLength, lead = b[p] & 0xFF, sizeLength = Integer.numberOfLeadingZeros(lead) - 23;
        if (lead == 0 || p + sizeLength > end) return null;
        long size = lead & (0xFF >> sizeLength);
        boolean unknown = size == (0xFF >> sizeLength);
        for (int i = 1; i < sizeLength; i++) {
            size = size << 8 | b[p + i] & 0xFF;
            unknown &= b[p + i] == (byte) 0xFF;
        }
        return new long[] { id, unknown ? -1L : size, p + sizeLength };
    }

    private static long number(byte[] b, int at, long size) {
        long v = 0;
        for (int i = 0; i < size && i < 8; i++) v = v << 8 | b[at + i] & 0xFF;
        return v;
    }

    private static SeekIndex matroska(TurboFile file, byte[] head, long length) throws IOException {
        long[] ebml = element(head, 0, head.length);
        if (ebml == null || ebml[1] < 0) return null;
        long[] segment = element(head, (int) (ebml[2] + ebml[1]), head.length);
        if (segment == null || segment[0] != 0x18538067L) return null;
        long base = segment[2], cuesAt = -1, video = -1;
        double scale = 1e6, duration = 0;
        for (int p = (int) base; p < head.length;) {
            long[] e = element(head, p, head.length);
            if (e == null || e[1] < 0) break;
            int body = (int) e[2];
            long next = e[2] + e[1];
            if (e[0] == 0x1C53BB6BL) cuesAt = p;
            if (e[0] == 0x114D9B74L && next <= head.length) cuesAt = Math.max(cuesAt, seekTarget(head, body, (int) next, base));
            if (e[0] == 0x1549A966L && next <= head.length) {
                for (int q = body; q < next;) {
                    long[] f = element(head, q, (int) next);
                    if (f == null || f[1] < 0 || f[2] + f[1] > next) break;
                    if (f[0] == 0x2AD7B1L) scale = number(head, (int) f[2], f[1]);
                    if (f[0] == 0x4489L) {
                        duration = f[1] == 4 ? Float.intBitsToFloat((int) number(head, (int) f[2], 4))
                            : Double.longBitsToDouble(number(head, (int) f[2], 8));
                    }
                    q = (int) (f[2] + f[1]);
                }
            }
            if (e[0] == 0x1654AE6BL) video = videoTrack(head, body, (int) Math.min(next, head.length));
            if (e[0] == 0x1F43B675L || next > head.length) break;
            p = (int) next;
        }
        duration = duration * scale / 1e9;
        if (duration > 0) file.setDuration(duration);
        if (cuesAt <= 0 || cuesAt >= length - 8) return null;
        byte[] cues = bytes(file, cuesAt, (int) Math.min(256 * 1024, length - cuesAt));
        long[] c = element(cues, 0, cues.length);
        if (c == null || c[0] != 0x1C53BB6BL || c[1] <= 0 || c[1] > 16 * 1024 * 1024) return null;
        int end = (int) (c[2] + c[1]);
        if (end > cues.length) cues = bytes(file, cuesAt, end);
        end = Math.min(end, cues.length);
        SeekIndex index = cuePoints(cues, (int) c[2], end, base, length, scale, duration, video);
        return index != null || video < 0 ? index : cuePoints(cues, (int) c[2], end, base, length, scale, duration, -1);
    }

    /** The player starts at a point of the video track. Points of sound and subtitle tracks lie megabytes away from it. */
    private static SeekIndex cuePoints(byte[] cues, int from, int end, long base, long length, double scale, double duration,
                                       long track) {
        double[] times = new double[1024];
        long[] offsets = new long[1024];
        int n = 0;
        for (int p = from; p < end;) {
            long[] point = element(cues, p, end);
            if (point == null || point[1] < 0) break;
            int stop = (int) Math.min(end, point[2] + point[1]);
            if (point[0] == 0xBBL) {
                double time = -1;
                long cluster = -1;
                for (int q = (int) point[2]; q < stop;) {
                    long[] f = element(cues, q, stop);
                    if (f == null || f[1] < 0) break;
                    int fieldEnd = (int) Math.min(stop, f[2] + f[1]);
                    if (f[0] == 0xB3L) time = number(cues, (int) f[2], f[1]) * scale / 1e9;
                    if (f[0] == 0xB7L && cluster < 0) {
                        long of = -1, at = -1;
                        for (int k = (int) f[2]; k < fieldEnd;) {
                            long[] t = element(cues, k, fieldEnd);
                            if (t == null || t[1] < 0) break;
                            if (t[0] == 0xF7L) of = number(cues, (int) t[2], t[1]);
                            if (t[0] == 0xF1L) at = base + number(cues, (int) t[2], t[1]);
                            k = (int) (t[2] + t[1]);
                        }
                        if (track < 0 || of == track) cluster = at;
                    }
                    q = fieldEnd;
                }
                if (time >= 0 && cluster > 0 && cluster < length && (n == 0 || time > times[n - 1])) {
                    if (n == times.length) {
                        times = Arrays.copyOf(times, n * 2);
                        offsets = Arrays.copyOf(offsets, n * 2);
                    }
                    times[n] = time;
                    offsets[n++] = cluster;
                }
            }
            p = stop;
        }
        return n == 0 ? null : new SeekIndex(Arrays.copyOf(times, n), Arrays.copyOf(offsets, n), duration);
    }

    /** Number of the first video track, or -1. */
    private static long videoTrack(byte[] b, int from, int to) {
        for (int p = from; p < to;) {
            long[] entry = element(b, p, to);
            if (entry == null || entry[1] < 0) return -1;
            int end = (int) Math.min(to, entry[2] + entry[1]);
            long number = -1, type = -1;
            for (int q = (int) entry[2]; entry[0] == 0xAEL && q < end;) {
                long[] f = element(b, q, end);
                if (f == null || f[1] < 0 || f[2] + f[1] > end) break;
                if (f[0] == 0xD7L) number = number(b, (int) f[2], f[1]);
                if (f[0] == 0x83L) type = number(b, (int) f[2], f[1]);
                q = (int) (f[2] + f[1]);
            }
            if (type == 1) return number;
            p = end;
        }
        return -1;
    }

    private static long seekTarget(byte[] b, int from, int to, long base) {
        for (int p = from; p < to;) {
            long[] seek = element(b, p, to);
            if (seek == null || seek[1] < 0) return -1;
            int end = (int) Math.min(to, seek[2] + seek[1]);
            long id = 0, position = -1;
            for (int q = (int) seek[2]; q < end;) {
                long[] f = element(b, q, end);
                if (f == null || f[1] < 0 || f[2] + f[1] > end) break;
                if (f[0] == 0x53ABL) id = number(b, (int) f[2], f[1]);
                if (f[0] == 0x53ACL) position = number(b, (int) f[2], f[1]);
                q = (int) (f[2] + f[1]);
            }
            if (id == 0x1C53BB6BL && position >= 0) return base + position;
            p = end;
        }
        return -1;
    }

    // ------------------------------------------------------------------------------------------------ MP4

    private static SeekIndex mp4(TurboFile file, long length) throws IOException {
        long at = 0;
        for (int i = 0; i < 12 && at < length - 16; i++) {
            byte[] h = bytes(file, at, 16);
            long size = u32(h, 0);
            if (size == 1) size = u64(h, 8);
            if (size == 0) size = length - at;
            if (size < 8) return null;
            if (u32(h, 4) == 0x6D6F6F76L) { // moov
                return size > 40L * 1024 * 1024 ? null : moov(file, bytes(file, at, (int) size), length);
            }
            at += size;
        }
        return null;
    }

    /** Body range {start, end} of the first child box of this type, or null. */
    private static int[] box(byte[] b, int from, int to, String type) {
        for (int p = from; p + 8 <= to;) {
            long size = u32(b, p);
            int header = 8;
            if (size == 1 && p + 16 <= to) {
                size = u64(b, p + 8);
                header = 16;
            }
            if (size == 0) size = to - p;
            if (size < header || p + size > to) return null;
            if (b[p + 4] == type.charAt(0) && b[p + 5] == type.charAt(1) && b[p + 6] == type.charAt(2) && b[p + 7] == type.charAt(3)) {
                return new int[] { p + header, (int) (p + size) };
            }
            p += size;
        }
        return null;
    }

    private static SeekIndex moov(TurboFile file, byte[] b, long length) {
        try {
            int[] moov = box(b, 0, b.length, "moov");
            if (moov == null) return null;
            for (int p = moov[0]; p + 8 <= moov[1]; p += (int) Math.max(8, u32(b, p))) {
                if (u32(b, p + 4) != 0x7472616BL) continue; // trak
                int[] mdia = box(b, p + 8, (int) (p + u32(b, p)), "mdia");
                int[] hdlr = mdia == null ? null : box(b, mdia[0], mdia[1], "hdlr");
                if (hdlr == null || u32(b, hdlr[0] + 8) != 0x76696465L) continue; // vide
                int[] mdhd = box(b, mdia[0], mdia[1], "mdhd"), minf = box(b, mdia[0], mdia[1], "minf");
                int[] stbl = box(b, minf[0], minf[1], "stbl");
                boolean wide = b[mdhd[0]] == 1;
                double scale = u32(b, mdhd[0] + (wide ? 20 : 12));
                double duration = (wide ? u64(b, mdhd[0] + 24) : u32(b, mdhd[0] + 16)) / scale;
                if (duration > 0) file.setDuration(duration);
                return samples(b, stbl, scale, duration, length);
            }
        } catch (IndexOutOfBoundsException | NullPointerException malformed) {
            return null;
        }
        return null;
    }

    private static SeekIndex samples(byte[] b, int[] stbl, double scale, double duration, long length) {
        int[] stts = box(b, stbl[0], stbl[1], "stts"), stsc = box(b, stbl[0], stbl[1], "stsc");
        int[] stss = box(b, stbl[0], stbl[1], "stss");
        int[] stco = box(b, stbl[0], stbl[1], "stco"), co64 = box(b, stbl[0], stbl[1], "co64");
        int[] chunks = stco != null ? stco : co64;
        int width = stco != null ? 4 : 8;
        int chunkCount = (int) u32(b, chunks[0] + 4), scCount = (int) u32(b, stsc[0] + 4);
        int ttCount = (int) u32(b, stts[0] + 4), syncCount = stss == null ? 0 : (int) u32(b, stss[0] + 4);
        double[] times = new double[chunkCount];
        long[] offsets = new long[chunkCount];
        int n = 0, sc = 0, tt = 0, sync = 0;
        long sample = 1, ttLeft = ttCount > 0 ? u32(b, stts[0] + 8) : 0, time = 0;
        // The offset of the chunk holding each keyframe is close enough: the player reads from there on.
        for (int chunk = 1; chunk <= chunkCount; chunk++) {
            while (sc + 1 < scCount && u32(b, stsc[0] + 8 + (sc + 1) * 12) <= chunk) sc++;
            long perChunk = u32(b, stsc[0] + 8 + sc * 12 + 4);
            boolean key = syncCount == 0;
            while (sync < syncCount && u32(b, stss[0] + 8 + sync * 4) < sample + perChunk) {
                key = true;
                sync++;
            }
            if (key) {
                long offset = width == 4 ? u32(b, chunks[0] + 8 + (chunk - 1) * 4) : u64(b, chunks[0] + 8 + (chunk - 1) * 8);
                if (offset < length) {
                    times[n] = time / scale;
                    offsets[n++] = offset;
                }
            }
            for (long left = perChunk; left > 0 && tt < ttCount;) {
                long step = Math.min(left, ttLeft);
                time += step * u32(b, stts[0] + 8 + tt * 8 + 4);
                left -= step;
                ttLeft -= step;
                if (ttLeft == 0 && ++tt < ttCount) ttLeft = u32(b, stts[0] + 8 + tt * 8);
            }
            sample += perChunk;
        }
        return n == 0 ? null : new SeekIndex(Arrays.copyOf(times, n), Arrays.copyOf(offsets, n), duration);
    }
}
