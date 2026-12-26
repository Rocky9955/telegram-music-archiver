# Where the server spends its time

Measured in December 2026, before and after [Use much less CPU per song](https://github.com/Rocky9955/telegram-music-archiver/commit/d3c5646).

In these flamegraphs, wider means more time, and what is below was called by what is above. Each picture shows shares
of its own total, so compare the numbers in the titles, not the widths. [flamegraphs.html](flamegraphs.html) has the
same graphs to zoom into: download it and open it in a browser.

## Saving a song while 500 others wait

Before, every query went to a helper thread and back (orange), and each saved song was compared with all waiting ones.

![Before: 413 ms per song](song-before.svg)

Now SQLite runs in the event loop, and only the songs that share a name with the saved one are looked at.

![After: 6.3 ms per song](song-after.svg)

## Dashboard refresh

![Before: 88 ms](dashboard-before.svg)

![After: 25 ms](dashboard-after.svg)

## All steps

Processor time in ms, median of three runs, old and new by turns. Both versions left identical data in every case.

| Step | Before | After | Faster |
| --- | --- | --- | --- |
| Saving a song, 500 waiting | 412.5 | 6.3 | 65× |
| Saving a song, 100 waiting | 59.4 | 6.1 | 9.7× |
| Saving a song, nothing waiting | 11.4 | 3.2 | 3.6× |
| Dashboard refresh | 87.8 | 25.0 | 3.5× |
| Finding the right version in a store | 21.5 | 13.3 | 1.6× |
| Queueing one album of an artist | 18.6 | 8.2 | 2.3× |
| A song from request to archive | 14.3 | 4.9 | 2.9× |
| Discovery, one round | 7.4 | 2.0 | 3.8× |
| One song asked for by BitChord | 3.75 | 0.99 | 3.8× |
| Importing one playlist song | 3.05 | 0.79 | 3.8× |
| Searching the library | 66.0 | 63.4 | no change |

These are benchmarks of the real code on a Windows PC, with stand-ins for Telegram and the bots. Handing work to
another thread costs less on Linux, so expect smaller factors there. The graphs were recorded with
[py-spy](https://github.com/benfred/py-spy).
