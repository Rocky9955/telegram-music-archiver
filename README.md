# BitChord Telegram Music Archiver

Lightweight, host-agnostic Python app (**FastAPI + Telethon + SQLite**) providing an automated, zero-disk Telegram music archiver for BitChord's `Unofficial Telegram music` Morphe patch.

## Key Features
- **Single persistent Telethon userbot** inside the same process as FastAPI (`--workers 1`).
- **Zero-disk audio handling**: Server-side copy via `forward_messages(..., drop_author=True)` preserving the full original caption (with media-reference `send_file` fallback if forwards are restricted).
- **Strict lossless filtering (≥ 16-bit)**:
  - Lossless bot and backup bot: Accepts `.flac` ≥ 16-bit only; rejects lossy/non-FLAC/archives.
  - Apple Music bot: Caption regex enforces lossless ALAC ≥ 16-bit (`.m4a`/`.alac`); rejects AAC and `< 16-bit`.
- **One copy per song**: Songs are recognised under their full, English or original-script title, so an archived song isn't downloaded again. Live, acoustic and remix versions stay separate (±3s duration tolerance). A better copy that arrives replaces the old one only **after** it has been copied.
- **The right version**: BitChord refuses a file that is more than 10 seconds longer or shorter than its song. So a version with the right length is preferred, all stores are asked before another length is taken, and a song that was linked to the wrong version is searched again. A link that the lossless bot's lookup finds also has to fit the title.
- **Nothing delivered is lost**: Every accepted upload is saved in SQLite before it is copied. Failed copies are retried, restarts resume them, and uploads missed while offline are collected (up to 500 per chat). A job is done only when its track is in the Archive.
- **10 download lanes plus a backup**:
  - 5 lanes for the lossless bot (one is kept free for live songs) and 5 for the Apple Music bot, both in private chats, with a third bot in Group 2 as the backup.
  - Spotify playlists that are mostly new are fetched with one command. Songs that don't arrive as lossless are then fetched one by one. Playlists you mostly have already are fetched song by song.
  - Spotify song and album links and YouTube links are read for their title and artist first, then searched like any other song. Other links are refused.
  - An Apple link that the Apple Music bot can't deliver goes to the backup bot at once. It takes one song at a time, so while it is busy the other stores are asked first.
  - A bot that keeps failing goes to the back of the line for 10 minutes and only helps out when every lane of the other bot is taken, one that is stuck or offline is left early, and songs wait while Telegram is out of reach.
  - Order of work: live songs, upcoming songs, direct requests, then playlists and albums, then songs picked by Discovery.
  - Both bots download albums at the same time: up to 4 with the lossless bot and 3 with the Apple Music bot, which gets the albums only Apple Music has and helps with the others. If Apple Music lacks one, the lossless bot gets it.
  - Order of sources: Tidal → Qobuz → Apple Music (US) → Apple Music (Japan) → the Apple Music bot's own search → the backup bot → YouTube ID lookup. Non-CJK songs on an Apple Music lane try Apple Music first.
  - Albums follow the same order and use Apple Music Japan only when nothing else has the album. If songs are missing, only those are queued.
- **Requests** come from the `POST /missing` webhook (`X-Webhook-Token` or `Authorization: Bearer <token>`), the Private Requests Channel and the dashboard.
- **Discovery** (off until you turn it on under **Settings → Picked for you**): reads your public ListenBrainz history and downloads music you are likely to play next. It runs only while nothing else is waiting and no bot, Telegram or the server has trouble, and it counts how many of its songs you played later. Times are India time.
  - **Albums, all day**: 90 a day from the lossless bot (Qobuz first, then Tidal) and 90 from the Apple Music bot, spread evenly over the day. You can change the number; 0 turns albums off. The artists you play most come first, then similar ones, up to 8 albums per visit. An album is fetched when at least half of it, or 8 songs, is new. Otherwise only its missing songs are fetched, one by one at night.
  - **Single songs, at night**: 12 am to 8 am from the backup bot, 4 am to 8 am from the other two, at most 2 songs per bot per minute (360 an hour). Songs missing from albums go first, then those that fit several of your plays. When your history is used up, the songs found so far lead to further ones.
  - **The right artist**: an album has to name the artist in full, and one that only Apple Music lists has to be on the page of the artist Tidal knows. So bands with the same or a similar name stay out.
  - **Stop** lasts until 12 am, and **Start** brings the schedule back. **Get single songs now** gets them by day too, until 8 am.
- **A switch for the backup bot** on the start page, for times when it is down. While it is off, no song goes there. Songs you ask for come from the other two bots.
- **"Picked for you" in BitChord**: Every morning at 8 (India time) the server chooses 120 songs that Discovery saved and you haven't played, at most 2 by one artist when there are enough. The BitChord patch keeps them as a playlist (`GET /picks`). A song that was shown and not played comes back after 14 days at the earliest.
- **Daily backup**: Every morning at 8:10 a copy of the database goes to your Telegram Saved Messages, and the last 7 days are kept. It has no logins or keys in it. **Settings → Backup** lists the backups and restores them; songs saved after the backup are then read from the Archive, and the replaced database stays on the server as `archiver.before-restore.db`.
- **Links for names with signs**: BitChord searches for "fen" when a song is called "FE!N", and Telegram doesn't find it that way. The server sends BitChord direct links for such songs (`GET /mappings`, all of them once a day per phone), so they play in lossless too.
- **Real artists for old files**: Files that name a store ("Tidal") in place of the artist get the name from inside the file when there is one. `GET` and `POST /api/library/artists` list and correct the others.
- **24/7 passive group harvester**: Captures qualifying lossless uploads in both download groups—including downloads triggered by other group members.
- **Web Settings & Dashboard**: Admin password login (signed `HttpOnly` cookie), Telegram API/phone/OTP/2FA login, dialog picker dropdowns, live queue/library views, manual archive rescan, and SSE live logs.

## Bring your own bots
The server doesn't come with any bots, and nothing is downloaded until you set yours under **Settings → Channels and bots** (or with `BOT_LOSSLESS`, `BOT_ALAC` and `BOT_BACKUP`):

| Setting | What the bot has to do |
| --- | --- |
| Tidal and Qobuz bot | Take a Tidal or Qobuz link in a private chat and answer with the lossless file |
| Apple Music bot | Take an Apple Music link in a private chat and answer with the ALAC file |
| Backup bot | The same for Apple Music links, in a group you choose |

One of the first two is enough to start. The commands sent to them and the replies they are expected to give are in `bot_worker.py` and `parser.py`; adapt those if your bots work differently. Only use bots whose owners allow it.

## Quick Start

### Option 1: Local script
```bash
cp .env.example .env   # optional; everything is configurable via the Settings
bash start.sh
```
Open `http://localhost:8000` (first run prompts you to create an admin password, then head to **Settings**).

### Option 2: Docker Compose (150 MB RAM cap)
```bash
cp .env.example .env
docker compose up -d --build
```
Settings, logins and the library (`config.json`, `archiver.db`) stay in `./data`.

### Keep it safe
- `./data` holds your Telegram login, store logins and webhook token. Anyone with that folder can use your Telegram account. Git ignores it; never share it.
- The first person to open a new server chooses its password. Set `ADMIN_PASSWORD` in `.env` before you put it on the internet.
- After 8 wrong passwords in 5 minutes, an address has to wait.

## Environment Variables (all optional)
See [.env.example](.env.example): `HOST`, `PORT`, `DATA_DIR`, `ADMIN_PASSWORD`, `WEBHOOK_TOKEN`, `TELEGRAM_API_ID`, `TELEGRAM_API_HASH`, `DOWNLOAD_GROUP_1_ID`, `DOWNLOAD_GROUP_2_ID`, `REQUESTS_CHANNEL_ID`, `ARCHIVE_CHANNEL_ID`, `BOT_BACKUP`, `BOT_ALAC`, `BOT_LOSSLESS`, `STEP_TIMEOUT`, `ALAC_MODE_TIMEOUT`, `DOWNLOAD_TIMEOUT`, `ALBUM_IDLE_TIMEOUT`, `MAX_FLOOD_WAIT`.

## Connecting BitChord's Morphe Patch Webhook
1. Copy **Webhook address** (`https://<your-host>/missing`) and **Secret token** from **Settings → BitChord**.
2. In BitChord with the webhook patch (patches 1.0.25 or later; `youtube_url` is sent from 2.1):
   - **In-app (recommended):** Open **Telegram settings → Advanced → Missing song webhook**, enter URL, secret token, and delay (default `4` s), toggle **Request missing songs** on, and tap **Test webhook**.
   - **Optional patch-time seed:** Pass `missingWebhookUrl` and `missingWebhookToken` options when patching with Morphe Manager or CLI (left blank by default).
3. When BitChord plays a track from another source, it waits the configured delay (cancelling immediately if skipped, paused, or switched to Telegram) and sends `POST /missing` with `{"title", "artists", "duration", "album", "media_id", "youtube_url"}`. `youtube_url` is the song's YouTube Music link, which finds songs the stores don't know by name.

## Running Tests
```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements-dev.txt
.venv/bin/python -m pytest
```

## More documentation
- [CONTEXT.md](CONTEXT.md): what the terms mean.
- [docs/plan.md](docs/plan.md): why the server works the way it does.
- [docs/performance](docs/performance/README.md): flamegraphs and what each step costs.
