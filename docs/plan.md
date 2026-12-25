# Efficiency plan

Goals, in order: no lost tracks, live speed, bulk speed, quality. Terms are defined in [CONTEXT.md](../CONTEXT.md).

Existing tracks and mappings are kept. Database changes only add tables or columns. Each phase can be released separately and starts with failing tests.

## Phase 1: never lose a track

1. Save each Delivered track to a `pending_copies` table before copying it. Today `mark_message_seen` runs first, so a failed copy or a restart loses the track.
2. Retry failed copies with growing delays, and resume them after a restart. After the last attempt, show them as failed with a retry button. A duplicate is preferred to a lost track.
3. Mark a request done only when its track is Archived, or an equal or better copy already is.
4. On startup, read messages missed while offline from both bot chats and both groups, up to 500 per chat.
5. Compare Delivered tracks with the album's track count. Mark a short album as a Partial Album and queue only the missing songs.

Done when tests that kill the server between delivery and copy still end with the track Archived and mapped.

## Phase 2: matching

1. **Bilingual titles**: search the full title first. If nothing reaches 83, retry with the English part only.
2. **CJK-only titles**: search the US store in the original script. Look up the same track ID in the JP, KR and TW stores to read its local name, and score against both names.
3. Split bracketed translations such as `썸 (Some)`, on both the request and the store result. Search with the first artist only when two artists find nothing.
4. Compare version words (live, remix, instrumental) in every known name. Use duration when BitChord sends it. All 27 upcoming songs in the live queue had none, so duration can't be the only protection.
5. **Title clutter**: strip `Official Video`, `MV`, `Visualiser`, `Lyrics` and similar, with or without brackets. Handling of slowed, reverb and sped-up versions stays the same.
6. **Apple search limit**: send searches through one paced queue, live songs first. Treat 403 and 429 as "blocked": pause, use other sources, and never cache them as "not found".

7. **Uploader names**: when the normal search fails and the title has the form `Artist - Song`, retry with that artist.
8. **No repeat downloads**: check the Archive under every known name, at two points.
   - When a request arrives, compare the full title and each half of a bilingual title.
   - After a store match is found and before a bot is asked, compare the store's title, artist and duration. If the track is already Archived, map the `media_id` to it and finish without downloading.
   - Save the names learned this way with the track, so the next request matches at once.

Done when the CJK test songs pass, a request for an Archived song under its Japanese, bilingual or English name starts no download, a live version is still treated as a different song, wrong-artist and wrong-version tests are rejected, and existing matching tests still pass.

## Phase 3: sources and bot errors

Order for CJK songs:

1. Tidal
2. Qobuz
3. Apple Music US
4. The Apple Music bot `/search`
5. The backup bot, using a direct Apple US link when there is one
6. YouTube ID through the lossless bot's link lookup, checking title and artist before downloading

Other songs keep their current order, without the Japan-store step, and gain step 6.

- Single songs never use Japan-store links. Albums use Tidal, Qobuz and Apple US first, and Japan only when none of those have the album.
- Spotify links are never sent to a bot, except whole playlists with `#tidal`.
- Every known error message ends the attempt immediately. The 3-minute limit applies only to real silence.
- Retry an upload error once, then move on. Treat a Dolby Atmos delivery as a failed source.
- Give the lossless bot a cooldown when it reports its limit of 5 requests.

## Phase 4: speed and priority

1. Order: Live Songs, Upcoming Songs, Manual Requests, then playlists and albums. This applies to downloads and to copying into the Archive.
2. Keep one lossless slot only for Live Songs.
3. Copy in batches of up to 10, live first, slowing down when Telegram asks. Tracks that need a rewritten caption are still copied one at a time. Each track keeps its own message ID, so BitChord mappings are unaffected.
4. When a Live Song is in a queued album, move that Covering Album to the front and keep the song's `media_id`, so it is mapped once Archived. If the album fails or lacks the song, request the song alone.

## Phase 5: removals

- The upgrader: `upgrader.py`, its dashboard card, `/api/archive/upgrade-scan`, `source="upgrade"` paths and their tests. In-place replacement stays for when a better copy happens to arrive.
- The old group-only mode (`donor_dm_mode=False`) and its checkbox. Group 1 passive collection and the backup bot stay.

## Phase 6: interface

Built on 24 December 2026 from a draft the owner approved:

- One box for songs, albums, playlists and artists. For an artist, the owner picks the albums and whether Qobuz and Apple Music are asked too. Tidal is always asked.
- One list with In progress, Needs attention and Finished, in plain words.
- A library with paging, a quality filter and links to the songs in Telegram.
- Settings in short sections. The technical log connects only while it is open.

## Not changing

One worker process, no heavy dependencies, no file storage on disk, and the current port settings. No second bot is started in parallel for a Live Song.
