# Handoff: fast streaming work (last updated 2027-01-01)

Read this first if you continue the "no switching, no lag, fast skipping" work.

**Goal (from the owner):** fast start, instant skipping, no pauses, on every server, on the computer, the TV and the phone.

**State:** released to everyone as 2.9.0 on 2027-01-01. **Do not publish another release or change `update.json` without the
owner's yes:** that reaches every user.

Checked before the release: the installers on GitHub's Mac and Windows machines (Windows also as an update over 2.8.1), the Linux
package, and the TV and phone apps on emulators. The Mac player crashes on GitHub's virtual graphics card, and 2.8.1 does the same
there, so on a Mac only the engine, skips and sound were checked, not the picture.

| App | State |
|---|---|
| TV | New engine in. The fast start (below) ran on a TV emulator only: **the owner's TV still has the build before it, in which HLS films can fail** (see "Learned the hard way"). |
| Phone | Same engine and player code as the TV. Measured on a phone emulator. **Never tried on a real phone.** |
| Computer | New engine, installed on the owner's laptop. |

## Next steps, in order

1. TV: update the owner's TV to 2.9.0, then measure starts and a long HLS film there.
2. Look at `scripts/logs.sh problems` for trouble with 2.9.0.
3. Phone: nobody has used the new version on a real phone. The owner has none. The emulator cannot show H.265 decoding, battery use or
   mobile data.
4. TV and phone: HLS and DASH films still load the old way. `SegmentCache.java` and the race between servers exist only on the
   computer.
5. Mac: nobody has watched a film with the new engine on a real Mac. Windows: only on GitHub's machine.

## Film start (2027-01-01, after the skip work)

From pressing Play to the picture, after two seconds on the film's page. Ten films, real servers, computer app:

| | Before | Now |
|---|---|---|
| Middle film | 2.8 s | 0.9 s |
| Films in 1 s or less | 0 of 10 | 8 of 10 |
| Slowest film | 7.2 s (12.9 to 21.8 s in earlier runs) | 6.4 s |
| Spinner gone, middle film | 3.9 s | 0.9 s |

The slowest is a 12.8 GB file on archive.org: 4 s until the servers that have it answer, then 2.5 s to open. With seven seconds on
its page it starts in 1.5 s. Phone emulator, two films: 1.4 to 5.5 s, before 4.1 to 16 s. TV emulator, different films: 0.9 and
3.0 s, before 4.8 and 7.8 s. A skip takes as long as before.

What did it:

- **The film's page finishes the search** (`BackendResolver`, silent prefetch) and Play takes the result. Before, Play threw a
  finished result without 4K away and searched again, which always cost 0.65 s, and everything after 15 s on the page.
- **The best match is opened while the search still runs** (`warm`). Of equally good copies the ready one plays (`readyFirst`).
  Quality and language are never given up for that. Refused links (401, 403, 404, 410) drop out before Play is pressed.
- **HLS on the computer: all playlists and first segments at once** (`StreamProxy.openAhead`, `HlsMaster`). ffmpeg asks for about
  forty small files one after another, 3 to 8 s.
- **A race between servers on the computer** (`DesktopController.slowOpening`). Not open after 1.5 s: the next server is made ready
  beside it and the first that is ready plays. A lower picture quality has to wait until 5 s. A source the viewer picked stays.
- **Subtitles are added after the first picture, and `async`.** mpv handles one client's commands in order, so slow subtitle
  downloads held back the message that takes the spinner away, for up to 5 s.

Measure with `node tests/bench/start.cjs APP_DIR[,OTHER_APP_DIR] FILMS.json [seconds on the page]`. It uses an invisible screen
(sway). `SERVERS=1` prints how long each search server took.

## Results on the TV

Sony TV with 2 GB of memory, a 4K film of 11.9 GB, Wi-Fi, the same remote presses, old and new version in turn on the same
evening. The server was slow and refused some connections.

| | Old | New |
|---|---|---|
| Start | 19.0 s and 5.9 s | 5.8 s and 4.8 s |
| Skip, average | 5.2 s (9 skips) | 1.8 s (8 skips) |
| Slowest skip | 8.9 s | 2.5 s |
| Changed stream by itself | once | never |

Other runs of the new version that evening, without an old run next to them: starts of 4.0 to 8.8 s, skips of 1.5 to 2.3 s on
average, the slowest 4.3 s. Then 520 s of film in 520 s: no pause. Memory 200 to 250 MB, as before. Always compare in turn: the
server changes more from hour to hour than the versions differ.

## Results on the phone

Pixel 9 emulator with Android 16, a real 1080p film from two film servers, the same touches, old and new version in turn.

| | Old | New |
|---|---|---|
| Skip along the timeline, average of 10 | 2.1 s | 0.85 s |
| Slowest | 4.0 s | 1.4 s |
| 10 s back or forward | 1.4 s (2 skips) | 0.8 s (4 skips) |
| Player opened to first picture, same servers | 2.7 s (6 starts) | 1.7 s (6 starts) |
| No picture within 25 s | 2 of 9 starts | 0 of 9 |

Searching for a stream takes 1.5 to 15 s before that and is the same in both versions. 76 s of film played in 76 s. Memory 240 to
270 MB instead of 170 to 200 MB. The emulator's H.265 decoder fails on some films; the app then switches to another stream.

## Results on the computer

`tests/bench/bench.py`, three runs each, real mpv, simulated internet. Seconds of film lost per skip: the wait and every
pause in the six seconds after it.

| Condition | Old | New | New, pointed at first | Start, old | Start, new |
|---|---|---|---|---|---|
| Slow line, 6 Mbps | 4.2 | 2.1 | 2.0 | 4.5 | 2.8 |
| Home line, 20 Mbps | 2.9 | 1.4 | 1.0 | 3.2 | 2.0 |
| Fast line, server nearby | 0.30 | 0.34 | 0.25 | 0.8 | 0.7 |
| Far server, 270 ms, 8 Mbps per connection | 2.8 | 0.8 | 0.33 | 5.3 | 3.4 |
| Packet loss | 0.9 | 0.4 | 0.17 | 2.7 | 2.2 |
| Connections that freeze | 5.3 | 0.6 | 0.25 | 8.9 | 2.1 |
| Server allows 4 connections | 1.9 | 1.3 | 1.3 | 1.9 | 2.5 |
| MP4 | 1.1 | 0.6 | 0.7 | 3.2 | 2.4 |
| HLS, slow line | 3.2 | 2.2 | 2.2 | 2.4 | 2.1 |
| HLS, server limits each connection | 4.0 | 1.2 | 0.9 | 5.8 | 4.5 |
| **Average** | **2.6** | **1.1** | **0.9** | **3.9** | **2.5** |

Not better: cold skips on a fast line to a nearby server, and the start on a server that allows only 4 connections. Single runs vary
by about half a second, so compare averages.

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

- **On Android only the film itself may go through `Films`.** It has room for one. For a while every HLS segment went in as a film of
  its own, sound and picture threw each other out, and playback failed with "Closed". `ParallelRangeDataSource.Factory` now gets the
  one address that is allowed, null for playlists.
- **The desktop engine has 384 MB for everything.** Without room on the disk, three films of 192 MB each and 256 MB of segments
  killed it. And G1 stores a 1 MB array in two 1 MB regions, so keep `-XX:G1HeapRegionSize=4m` in `electron/engine.js`.
- **`time-pos` stands at 0 while a film whose time starts below zero already plays.** Measure with `audio-pts`.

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

- **Android: closing a TLS socket on the main thread throws `NetworkOnMainThreadException`.** Skips start there, so `TurboFile`
  closes connections on its own `CLOSER` threads.
- **A test right after a skip is unfair.** A slow line still delivers what was cancelled, so one connection looks slower than it
  is. `SegmentCache` then chose several connections for the rest of the film. It now compares with `bestAlone`.
- **Time a small answer from the request, not from the first read.** By then all of it has arrived and the speed looks huge.

## The engine on the TV and the phone

- `TurboFile`, `TurboCache`, `Wire`, `SeekIndex` and `ArchiveMirrors` are the same files in all three apps. Edit the computer's copy,
  then copy it to `freedooom/src` and `freedooom-mobile/src`. They must stay Java 11.
- `Films.java` sizes it for the device: memory only, 36 blocks of 1 MB when the app's heap is below 384 MB, otherwise 72. Only https.
- `ParallelRangeDataSource.openFilm` reads from the engine, and the older path takes over when a server does not support it.
- `NativePlayer.jump` announces a skip and picks the keyframe. `PlayerControls` sends `hint:SECONDS` when the aimed time has
  not changed for 150 ms. Playback starts with 0.5 s in the buffer, or 2 s after it ran dry.
- Private details (the owner's TV, paths) are in `HANDOFF.private.md`, which git ignores.

## Build and test

HLS opening: `tests/StartChecks.java`, run like `ProxyChecks`.

Commands are in `AGENTS.md`. In addition:

    cd freedooom-desktop
    # after changing a file listed in engine/V9-ENGINE.sha256, regenerate that file, then:
    bash scripts/engine.sh
    javac -cp build/freedooom-engine.jar -d /tmp/fd-turbo tests/TurboChecks.java
    java -ea -cp /tmp/fd-turbo:build/freedooom-engine.jar com.freedooom.tv.TurboChecks
    LAGOON_NO_ACTIVITY=1 node_modules/.bin/electron tests/smoke.cjs --live

Passing on 2027-01-01: TurboChecks, ProxyChecks, desktop-unit, smoke, smoke --live, and the TV and phone suites, which now
include TurboChecks. `smoke --live` depends on the film sites: when one is down it fails with the old version too.

Benchmark (Linux, no admin rights needed): `python3 tests/bench/bench.py WORK_DIR all 3`. `WORK_DIR` needs `films/` (named in
`COND`), `old/` and `new/` (each with the compiled engine and `Host.java`; `HostLog.java` for the new one) and `server/`
(`RangeServer.java`).

