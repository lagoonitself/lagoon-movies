package com.freedooom.tv;

/** Decisions that stop playback from hopping between copies of the same title. */
final class PlaybackRecovery {
    private PlaybackRecovery() {}

    /**
     * AAC Main profile. Android's AAC decoder says it supports every audio/mp4a-latm track, then fails on this
     * one with ERROR_CODE_DECODING_FAILED, so it has to go to the FFmpeg decoder instead.
     */
    static boolean isAacMain(String codecs) {
        return codecs != null && codecs.trim().equalsIgnoreCase("mp4a.40.1");
    }

    /**
     * Largest file worth trying after this copy kept stalling, or 0 for no limit. Another copy of the same size
     * needs the same speed and would stall too.
     */
    static long sizeLimitAfterStall(long stalledBytes) {
        return stalledBytes > 0L ? stalledBytes * 6L / 10L : 0L;
    }

    /** True when a stalled copy set a limit and this one is not known to be light enough. */
    static boolean tooHeavy(long limitBytes, long fileBytes, boolean is4K) {
        if (limitBytes <= 0L) return false;
        return fileBytes > 0L ? fileBytes > limitBytes : is4K;
    }
}
