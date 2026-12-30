# BitChord Telegram Music Archiver

Collects lossless music that Telegram bots deliver and keeps one copy of each track in a private archive that BitChord plays from.

## Language

### Requests

**Live Song**:
A song someone is trying to play in BitChord right now. It outranks every other request.
_Avoid_: Webhook song, express song

**Upcoming Song**:
A song in BitChord's play queue that hasn't been reached yet. It ranks just below a Live Song.
_Avoid_: Batch song, prefetch

**Manual Request**:
A song, album or link the owner asked for directly. It ranks below an Upcoming Song and above playlist and discography imports.

**Covering Album**:
A requested album that contains a song someone also asked for. The album is fetched in place of the song and takes on the song's rank.
_Avoid_: Active album, parent album

**Discovery**:
The search for songs nobody asked for yet but the owner is likely to play. It ranks below every request.
_Avoid_: Random downloader, recommendations

**Picked Song**:
A song Discovery chose. It becomes an ordinary request as soon as someone asks for it.

**Picked Album**:
An album Discovery chose, by an artist the owner plays or a similar one. Songs it lacks become Picked Songs, which go before the others at night.

**Daily Picks**:
The songs BitChord shows as today's "Picked for you" playlist: Picked Songs that are Archived and were never played.
_Avoid_: Mix, recommendations, Discovery list

**Radio**:
The list of about 50 songs YouTube Music plays after a given song. Discovery counts each Radio a song appears in as one vote.
_Avoid_: Mix, playlist

### Results

**Donor Bot**:
A Telegram bot that delivers audio in answer to a request.
_Avoid_: Download bot, provider

**Delivered**:
A Donor Bot has uploaded the audio, but it isn't in the Archive yet.
_Avoid_: Done, downloaded

**Archived**:
The track is in the Archive under its own message ID. Only this makes a request done.
_Avoid_: Done, copied

**Partial Album**:
An album with some tracks Archived and at least one missing. Only the missing songs are requested again.
_Avoid_: Failed album, incomplete download

### Storage

**Archive**:
The private Telegram channel holding the one kept copy of each track.
_Avoid_: Library, archive channel

**Backup**:
A copy of the database in the owner's Saved Messages. It holds Mappings and names, not songs and not logins.
_Avoid_: Snapshot, export

**Mapping**:
The link from a BitChord song to the message ID of its Archived track.
