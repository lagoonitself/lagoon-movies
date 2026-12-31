package com.freedooom.tv;

import android.app.ActivityManager;
import android.content.Context;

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
