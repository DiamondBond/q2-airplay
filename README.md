# q2-airplay

AirPlay for [Q2 Pod](https://github.com/DiamondBond/q2-pod) on the Shanling Q2: what the Q2 plays, on an
AirPlay speaker on the same Wi-Fi. That includes Sonos, HomePod, Apple TV and AirPort Express, and other
AirPlay 1 and 2 speakers. It also plays on Google Cast speakers and groups: Chromecast, Chromecast Audio,
Google Home and Nest speakers, Nest Hub, and Cast speaker groups.

It needs Q2 Pod 1.8.1 or later: the audio tap in the player, the lyrics and volume handling, and the
AirPlay row on Now Playing's ⋯ page. It runs as root (`root=1` in its `q2app`; Q2 Pod 1.9.1 and later
run other card apps without it): PTP timing listens on UDP ports 319 and 320, and the app and
cliairplay run at the player's priority.

## Use

1. Install it from **Library → App Store → AirPlay**.
2. On **Now Playing**, open the ⋯ page and pick **AirPlay**.
3. Pick a speaker. AirPlay and Google Cast speakers and groups are in one list. The Q2 goes quiet, and
   about a second later (a few seconds for Google Cast) the speaker plays what the Q2 plays.
4. To play on the Q2 again, pick **This Q2**.

While a speaker plays:

- **Volume:** the wheel and keys set the speaker's volume, kept apart from the earphones': changing
  one never changes the other, and the Q2 stays silent until your earphones' level is back.
  - When you pick a speaker, the Q2 shows its real volume if the speaker reports it (AirPlay 2
    speakers give it before connecting), else the level it had last from the Q2.
  - The Q2 doesn't hear about changes made in the speaker's own app while it plays; your next turn of
    the wheel sets the speaker from the Q2's number.
  - The Volume Limit is for earphones, so it's lifted while a speaker plays.
- **Delay:** the speaker plays a fixed delay behind the Q2, 1 s by default. It's set on the AirPlay page
  (0.75–3 s); more rides out weak Wi-Fi.
- **Pause, skip and seek:** the speaker does the same, the delay later. A pause stops it exactly where
  the Q2 paused, with nothing lost.
- **Lyrics:** they follow the speaker, not the Q2.
- **The speaker's display:** shows the song's title, artist, album and cover. The cover comes from a
  `cover.jpg` (or `folder.jpg`, `front.jpg`…) beside the song, else the picture in the file.
- **The Q2's EQ:** it's for your earphones, so it's left out. The speaker gets the song as it is.
- **Sound quality:** it goes out as lossless ALAC at 44.1 kHz/16-bit, what AirPlay carries.
  16-bit/44.1 kHz songs arrive bit for bit. Hi-res ones are converted on the Q2.

If the sound drops, the AirPlay page's **Dropouts** line says how many there were and what caused the
last one: the Q2's player stopping, audio reaching the speaker late over Wi-Fi, the speaker losing the
Q2's clock, or the connection ending.

### Google Cast

A Google Cast speaker plays the same audio, sent as lossless 16-bit/44.1 kHz WAV. It keeps a few seconds
of it in its buffer, so it plays a few seconds behind the Q2:

- **Pause, skip and seek:** a pause stops the speaker at once. After Play, a skip or a seek, the speaker
  starts again a few seconds later. The Delay setting is for AirPlay only.
- **Stopping on the speaker:** pausing or stopping it on the speaker (or "Hey Google, stop") gives the
  sound back to the Q2. So does another app casting to the speaker.
- **A speaker with a display** shows the title, artist, album and cover. When one song runs into the
  next, it keeps the first song's title until you pause, skip or seek.
- **Volume** works as for AirPlay: the Q2 shows the speaker's own volume when you pick it, and the wheel
  sets it.
- **The Q2's EQ** is left out, and **DSD** isn't sent.

What can't be played on a speaker: DSD (it goes to the Q2's DAC untouched). Spotify, Internet Radio and
Videos have their own players, which this doesn't reach.

## How it works

- **The audio:** Q2 Pod's player (hciplayer) has a filter that puts what plays into a ring in
  `/tmp/q2cast`, at 44.1 kHz, while this app reads it. It also marks seeks and skips, and silences the
  Q2's own output once a speaker plays.
- **The app** (`cmd/q2-airplay`):
  - finds speakers over mDNS (`_airplay._tcp`, `_raop._tcp`, `_googlecast._tcp`);
  - draws the speaker page over Q2SPOT/1, as Q2 Pod's other card apps do;
  - hands the audio to cliairplay, a fixed delay behind the tap (`cast.go`).
- **The sender:** cliairplay is [Music Assistant's AirPlay sender](https://github.com/music-assistant/airplay-cli),
  built for the Q2 by `contrib/shanlingq2/build-cliairplay.sh`. It does the protocol work: pairing,
  PTP timing, the buffered stream Sonos speakers take, and the speaker's now-playing. Its clock, which
  the speaker follows, is the Q2's raw monotonic one, so the Q2 setting its clock from the network (each
  time Wi-Fi connects) never jolts the speaker.
- **Google Cast:** the app speaks the Cast protocol itself (`googlecast.go`). It starts the speaker's
  Default Media Receiver and tells it to load an endless WAV stream of the tap. The app serves that
  stream from the Q2 over HTTP. Each Play, skip or seek loads a new stream.
- **AirPlay 2 or 1:** AirPlay 2 comes first. If it can't connect, the app tries the speaker over AirPlay 1.
  A connection that worked is tried the same way again if it's lost.
- **Battery:** audio is sent in 200 ms bursts, so the Wi-Fi can doze between them. Paused, the stream
  stops; nothing is looked for or sent until the page opens or a speaker is chosen. The app ends by
  itself once unused for 10 minutes.

## Build

    contrib/shanlingq2/build.sh 'Q2 Firmware V1.32.zip'

This needs Go 1.22 or later, plus what `build-cliairplay.sh` lists (clang, lld, git, curl, unsquashfs,
python3). cliairplay links against the Q2's own glibc, libstdc++ and libcrypto, taken from Shanling's
firmware ZIP, which isn't public. So releases are built and published locally, never by GitHub
Actions: raise `cmd/q2-airplay/main.go`'s version, commit and push `main`, then

    contrib/shanlingq2/release.sh 'Q2 Firmware V1.32.zip'

builds the committed tree and publishes its zip with `gh` (signed in, with write access to the repo) as
the release's only asset, under the version's tag. Q2 Pod's App Store reads only a new tag as an update.

Tests: `go test ./...` and `python3 contrib/shanlingq2/test_launcher.py`. `TestEngine` runs the casting
engine against a simulated player filter and a stand-in cliairplay.

## Licence

GPL-3.0-or-later (`LICENSE`). cliairplay is GPL-3.0; the zip's `.airplay/SOURCES` names the sources each
build used.
