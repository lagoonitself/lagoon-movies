# Handoff: fast streaming work (last updated 2027-01-01)

Read this first if you continue the "no switching, no lag, fast skipping" work.

**Goal (from the owner):** fast start, instant skipping, no pauses, on every server, on the computer, the TV and the phone.

**State:** branch `fix/aac-main-switching`, based on `main` 87180d8. Pushing that branch is allowed. **Do not
publish a release or change `update.json` without the owner's yes:** that reaches every user.

| App | State |
|---|---|
| TV | Earlier fixes installed on the owner's Sony TV. Does not have the new engine. |
| Phone | Same earlier fixes in the code, tests and build pass. Never tried on a real phone. No new engine. |
| Computer | New engine built and installed on the owner's laptop. Benchmarked and faster. |

## Next steps, in order

1. TV: bring the engine over, see "Porting to the TV". Then the phone.
2. Computer: `ParallelRangeFetcher.java` still has the old speed-measurement bug (fallback path only).
3. Computer: the app sometimes starts with an empty provider list. `get('/sites')` fails once at start and is not repeated.
   `tests/smoke.cjs` then stops at `providers.length > 0`. The old version did this too.
4. Mac and Windows: the code is portable Java and Lua, but nobody has run the new engine there.

## Results on the computer

`tests/bench/bench.py`, three to five runs each, real mpv, simulated internet. Seconds of film lost per skip: the wait and every
pause in the six seconds after it.

| Condition | Old | New | New, pointed at first |
|---|---|---|---|
| Slow line, 6 Mbps | 4.4 | 2.0 | 1.8 |
| Home line, 20 Mbps | 2.8 | 1.2 | 1.0 |
| Fast line, server nearby | 0.28 | 0.36 | 0.12 |
| Far server, 270 ms, 8 Mbps per connection | 2.2 | 0.6 | 0.4 |
| Packet loss | 1.0 | 0.5 | 0.2 |
| Connections that freeze | 5.3 | 0.6 | 0.3 |
| Server allows 4 connections | 1.7 | 0.9 | 0.7 |
| MP4 | 1.1 | 0.5 | 0.6 |
| HLS, slow line | 3.1 | 2.2 | 3.0 |
| HLS, server limits each connection | 4.0 | 1.3 | 0.75 |

Only cold skips on a fast line to a nearby server are not better.

## How the new engine works (`freedooom-desktop/engine/src/com/freedooom/tv/`)

- `TurboFile.java`: one film, downloaded once into 1 MB blocks on disk and shared by every read. 24 connections: 12 fill, 12
  stay ready for skips. Piece size depends on when the piece is needed. Late pieces are split or fetched twice. `nextLocked`
  is the scheduler.
- `Wire.java`: one persistent HTTP connection. `SeekIndex.java`: time to byte position, from MKV cues or the MP4 index.
- `TurboCache.java`: keeps the last 3 films, deletes the files at start and exit. `ArchiveMirrors.java`: the Internet Archive's
  second server for the same file. `SegmentCache.java`: loads HLS/DASH segments ahead.
- `StreamProxy.java`: tries the engine first, then the old path. `jump`, `hint`, `ready` and `prepare` are called by
  `MpvPlayer.java`. `mpv/freedooom.lua` sends `hint:SECONDS` while the pointer is over the timeline.

## Learned the hard way

- **Cutting a connection costs over a second** (new handshake), and busy servers refuse new ones. Keep some ready, let short
  pieces finish, connect first and choose the piece after.
- **Use only the video track's cues.** Those of audio and subtitles are megabytes away, so prefetching hits the wrong place.
- **mpv `--demuxer-mkv-subtitle-preroll=no`.** The default starts every skip seconds early: 3.4 MB extra on this film. The cost is
  that a subtitle line already showing at that moment may be missing.
- **The line can be the limit, or the server can.** Many connections help only in the second case and hurt in the first.
  `crowdedLocked` tells them apart; `allowedLocked` limits what is on its way. The same choice for HLS is `splitting`.
- **Waiting for 2 to 3 seconds of film before playing made pauses worse, not better.** `--cache-pause-wait=0.5` was best.
- **`HttpURLConnection.disconnect()` can block for seconds** while another thread reads. Never call it under a lock.
- **mpv ignores `--demuxer-readahead-secs` when `--cache=yes`** and reads until `demuxer-max-bytes`. `MpvPlayer` sets
  `cache-secs` to 10 when the engine holds the buffer and 3600 when it does not.
- **Never cut off mpv's HTTP response in the middle.** mpv 0.42 hangs and the skip never finishes.
- **Do not let frozen answers into the average wait**, or the engine becomes too patient. When all connections hang at once, the
  waiting reader has to clear them.
- **AAC Main audio** (`mp4a.40.1`) crashes the TV's decoder, which caused the constant switching. Those tracks also sound muffled
  because they have nothing above 8 kHz, so they rank last and the Dolby copy is preferred.

## Porting to the TV

The TV uses ExoPlayer, not mpv, and has 2 GB of memory, so this is a port and not a copy.

- Replace `ParallelRangeDataSource` with a `DataSource` that reads from `TurboFile`. Use `MemoryStore` with 40 to 60 blocks: the app's heap
  is 174 MB and constant writing wears the TV's storage.
- Start with 8 + 6 connections, window 30 to 60 s. The behind-the-playhead part switches itself off with little memory.
- `Wire` uses raw sockets: only https, because of the app's cleartext rule. Android sources must stay Java 11.
- Call `jumpTime` when a skip starts and `hintTime` while the remote moves along the timeline. Use
  `SeekParameters.PREVIOUS_SYNC` for long skips.
- Private details (the owner's TV, paths) are in `HANDOFF.private.md`, which git ignores.

## Build and test

Commands are in `AGENTS.md`. In addition:

    cd freedooom-desktop
    # after changing a file listed in engine/V9-ENGINE.sha256, regenerate that file, then:
    bash scripts/engine.sh
    javac -cp build/freedooom-engine.jar -d /tmp/fd-turbo tests/TurboChecks.java
    java -ea -cp /tmp/fd-turbo:build/freedooom-engine.jar com.freedooom.tv.TurboChecks
    LAGOON_NO_ACTIVITY=1 node_modules/.bin/electron tests/smoke.cjs --live

Passing on 2026-12-31: TurboChecks, ProxyChecks, desktop-unit, smoke, smoke --live, and the TV and phone suites (before the
computer work; their code has not changed since).

Benchmark (Linux, no admin rights needed): `python3 tests/bench/bench.py WORK_DIR all 3`. `WORK_DIR` needs `films/` (named in
`COND`), `old/` and `new/` (each with the compiled engine and `Host.java`; `HostLog.java` for the new one) and `server/`
(`RangeServer.java`).

