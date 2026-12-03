# Ekho — link in, Nostr mirror bot out

**Ekho** takes a link — above all a Twitter/X profile link — and builds a
working Nostr bot that re-hosts that source's posts on Nostr: text, photos
and videos included. Paste a link, get a mirror.

The name is for **Echo**, the nymph of Greek myth who was cursed to repeat
only what others said. Europe never had a god of echoes; the nymph is the
honest pick for a bot whose whole job is faithful repetition.

```
ekho create <url>    # Telegram channel / Twitter(X) profile / YouTube channel
ekho list            # every bot: source -> npub/link -> service state
ekho remove <slug>   # ekho-created bots only (service + folder + keys)
```

## What `create` does

1. **Classify** the link:
   - **Twitter/X** in any of these shapes — `x.com/<user>` /
     `twitter.com/<user>` (including `www.`/`mobile.` hosts, mixed case, a
     leading `@` on the handle, and any profile subpath such as `/media` or
     a `/status/<id>` tweet link, which mints the *author's* mirror), a
     Nitter mirror profile link, or a raw `@handle` / bare handle with no
     URL at all.
   - **Telegram**: `t.me/<name>` (public channels only).
   - **YouTube**: `youtube.com/channel/UC…`, `/@handle`, `/c/…`, `/user/…`
     (handles are resolved to channel ids).
   Anything else exits 3 with the reason.
2. **Duplicate check** against every existing bot's config plus the Ekho
   registry. Already mirrored → prints the existing bot's link, exit 2.
   A twin is never created.
3. **Assemble** the bot folder from the template for the source type,
   generate a **fresh keypair** (written only into the bot's `config.json`,
   mode 0600, never printed — only the npub leaves the factory), and
   **seed state from now**: current feed items / channel posts are marked
   seen, so the bot starts with the *next* post, not a history flood.
4. **Kind-0 profile** built from the source's own public identity: name,
   avatar and banner fetched from the source, media re-hosted on Blossom,
   and an `about` of the form *"Unofficial mirror of \<original URL\> —
   posts are mirrored automatically from the original source."* The bot
   carries only the source's identity — nothing about the operator.
5. **Service**: a `nostr-bot-<slug>.service` systemd --user unit
   (Restart=on-failure, RestartSec=30, MemoryMax=512M), enabled and
   started, with the first poll cycle verified in the journal. Any failure
   rolls everything back — no half-born bots.
6. Prints `CREATED <slug>` / `NPUB …` / `LINK https://njump.me/…` /
   `MIRRORS <source>`.

Exit codes: 0 ok · 1 failed (rolled back) · 2 already mirrored ·
3 unsupported link · 4 host not ready (Node.js not installed).

## How Twitter/X mirroring works

Direct X access doesn't work from a self-hosted box — no account, no API
key, and x.com refuses scripted fetches. The mechanism is the network of
volunteer **Nitter mirrors**, which serve each account as an RSS feed.
Ekho treats them as what they are: individually unreliable.

- **Ordered fallback list.** A Twitter bot's config carries one primary
  feed plus `feed_mirrors`: the same account's feed URL on every known
  mirror, in order. Each poll cycle the bot walks the list until one feed
  parses and polls only that winner. (The mirrors must *not* all sit in
  `feeds[]` — each feed entry is processed independently and would
  double-post everything.)
- **Host-independent dedupe.** Mirrors disagree about item identity:
  guid/link hosts differ per mirror, and some give the bare numeric id.
  Ekho keys Twitter items on the **numeric status id** extracted from
  guid or link (`tw:<id>`), so failing over to another mirror mid-life
  never re-posts the backlog and never skips a post. The factory seeds
  exactly the same key form at mint time. Non-Twitter items keep the
  classic `guid || link || title` key.
- **Seeding with fallback.** At mint time the seed walk uses the same
  ordered list — a dead or rate-limited mirror can't roll back a create.
- **Profile.** Display name and avatar come from the first mirror feed
  that parses (the feed title and image are the source's own). No feed
  carries the banner, and most mirrors refuse profile HTML, so the banner
  is scraped best-effort from the one mirror that serves full profile
  pages, decoding its proxied `/pic/` URL back to the direct
  `pbs.twimg.com/profile_banners/…` URL. A missing banner never blocks a
  mint.
- **Watermark / state.** Each bot keeps a `cache.json` of seen item keys
  (last 1000) — that set *is* the watermark: anything not in it and newer
  than the seed is posted, oldest first. A durable `posts.log` records
  every accepted post (time, event id, source item id, relay count);
  an item is only marked seen after at least one relay accepts it, so a
  total relay outage retries next cycle instead of losing the post.

Mirrors die under legal pressure from X without warning. The fallback
list is the shrug: when one dies, the next cycle just uses another.

Telegram bots scrape `t.me/s/<name>` every 5 minutes and dedupe on the
channel's post ids (`sent_posts.json`). YouTube bots poll the channel's
`videos.xml` feed with the RSS template — new uploads and livestream
starts surface as feed entries; the video stays a link and its thumbnail
is attached.

## Media rules

- Pictures and videos carried by a source post are **re-hosted on
  Blossom** (BUD-01 auth, kind 24242) and attached to the note so they
  render as native Nostr media. YouTube: thumbnail attached, video stays
  a link.
- **Media never persists on the host.** Download → upload → post →
  delete, in a per-item temp dir removed in a `finally` on every path.
  A bot's folder accumulates zero media files over its life.
- Upload failure or an oversized file (>100 MB) → the note still posts
  as text + source link; the failure is logged; the bot never dies.
- One sick relay never kills a bot either: publishes are raced per relay
  with timeouts, and relay faults are swallowed by a process-level guard.

## Configuration

Ekho is configured at two levels:

- **Factory defaults** — relay sets for new bots, the Twitter mirror
  fallback list, the banner mirror, the Blossom server. Built-in defaults
  live at the top of `lib/factory.js`; override any of them by copying
  `factory.config.example.json` to `factory.config.json` in the Ekho
  home directory and editing. No code changes needed.
- **Per-bot config** — each bot's own `config.json` (generated at mint):
  its keypair, feeds, mirror list, relays, Blossom server.
  `examples/bot-config.example.json` shows the exact shape. Keys are
  generated fresh per bot and read from that file at runtime; there is
  no shared or committed key anywhere in this repo.

Environment: `BOTS_ROOT` (default `~/nostr-bots`), `UNITS_DIR`
(default `~/.config/systemd/user`), `FACTORY_HOME`, and
`FACTORY_DRY_RUN=1` to rehearse a create without touching systemd or
publishing the profile.

## Layout

```
ekho                     # bash CLI
lib/factory.js           # classify / dup-scan / keygen / seed / profile
lib/media.js             # download -> Blossom -> delete pipeline
templates/telegram/      # Telegram mirror bot template
templates/rss/           # RSS / Twitter / YouTube mirror bot template
factory.config.example.json
examples/bot-config.example.json
registry.json            # created by install.sh; ekho-created bots
```

## Install

Requires Linux with systemd --user and Node.js 20+.

```
./install.sh   # permissions, bots root, empty registry, npm dependencies
./ekho create https://x.com/exampleuser
```

## License

MIT — see [LICENSE](LICENSE).
