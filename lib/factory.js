#!/usr/bin/env node
// factory.js — node helper for the bot factory. All Nostr-facing steps
// live here (keygen, config writing, state seeding, kind-0 profile,
// duplicate scan, registry). Secrets are written straight into the new
// bot's config.json (0600) and are NEVER printed — only npubs leave
// this process.
const fs = require('fs');
const os = require('os');
const path = require('path');
const axios = require('axios');
const cheerio = require('cheerio');
const Parser = require('rss-parser');
globalThis.WebSocket = require('ws'); // before nostr-tools, always: Node's built-in WebSocket can kill the process when a relay connection fails (RangeError); the ws package fails gracefully.
process.on('uncaughtException', (e) => { console.error('guard swallowed:', (e && e.message) || e); });
const { generateSecretKey, getPublicKey, finalizeEvent, nip19 } = require('nostr-tools');
const { Relay } = require('nostr-tools/relay');
const { rehostMedia, UA } = require('./media');

const FACTORY_HOME = process.env.FACTORY_HOME || path.join(__dirname, '..');
const BOTS_ROOT = process.env.BOTS_ROOT || path.join(os.homedir(), 'nostr-bots');
const REGISTRY_FILE = path.join(FACTORY_HOME, 'registry.json');

// Optional operator overrides: drop a factory.config.json in
// FACTORY_HOME (see factory.config.example.json) to change the relay
// sets new bots are configured with, the Twitter mirror fallback list,
// the banner mirror, or the Blossom server — without editing code.
// Anything omitted keeps the defaults below.
let OVERRIDES = {};
try {
  OVERRIDES = JSON.parse(fs.readFileSync(path.join(FACTORY_HOME, 'factory.config.json'), 'utf8'));
} catch {}

const TELEGRAM_RELAYS = OVERRIDES.telegramRelays || [
  'wss://relay.snort.social',
  'wss://relay.primal.net',
  'wss://relay-rpi.edufeed.org',
  'wss://nostr-01.yakihonne.com/',
  'wss://relay.ditto.pub',
];
const RSS_RELAYS = OVERRIDES.rssRelays || ['wss://relay.snort.social', 'wss://relay.primal.net', 'wss://relay-rpi.edufeed.org', 'wss://nostr-01.yakihonne.com/', 'wss://relay.ditto.pub'];
const BLOSSOM = OVERRIDES.blossomServer || 'https://blossom.primal.net';
// Twitter/X mirrors, in fallback order. Mirrors die under legal
// pressure from X without warning, so nothing may hard-code one host:
// feed construction, dup-scan, seeding and profile all walk this list.
// The first entry is the primary new bots are configured with.
const TWITTER_MIRRORS = OVERRIDES.twitterMirrors || [
  'https://shitter.thepixora.com',
  'https://nitter.netbub.com',
  'https://nitter.mie.foundation',
  'https://nitter.kareem.one',
];
const TWITTER_MIRROR_HOSTS = TWITTER_MIRRORS.map((u) => new URL(u).hostname);
// The one mirror that serves full profile HTML (banner source). Used
// once per mint, best-effort only.
const BANNER_MIRROR = OVERRIDES.bannerMirror || 'https://nitter.mie.foundation';

function twitterFeedUrls(user) {
  return TWITTER_MIRRORS.map((m) => `${m}/${user}/rss`);
}

// Host-independent dedupe key for a Twitter feed item: the numeric
// status id, so the same tweet seen via different mirrors (whose
// guid/link hosts differ) is the same item. MUST match the key the RSS
// template computes (templates/rss/index.js dedupeKey).
function twitterItemKey(item) {
  if (!item) return null;
  // Nitter mirrors disagree on guid form: some give the bare numeric
  // status id, others a full .../status/<id> URL (in guid or link).
  // Normalize both to tw:<id> so seed and runtime keys always agree.
  for (const v of [item.guid, item.link]) {
    if (!v) continue;
    const s = String(v);
    const m = s.match(/status\/(\d+)/) || s.match(/^\s*(\d{6,})\s*$/);
    if (m) return `tw:${m[1]}`;
  }
  return null;
}

// If feedUrl is a Twitter mirror feed (any known mirror host), return
// its handle; else null. Legacy shitter feeds keep matching, so the
// existing fleet's registry entries still dedupe.
function twitterHandleFromFeed(feedUrl) {
  try {
    const u = new URL(feedUrl);
    if (!TWITTER_MIRROR_HOSTS.includes(u.hostname.toLowerCase())) return null;
    const segs = u.pathname.split('/').filter(Boolean);
    if (segs.length === 2 && segs[1].toLowerCase() === 'rss') return segs[0].replace(/^@/, '');
    return null;
  } catch {
    return null;
  }
}

// Parse the first mirror feed that answers for `user`, walking
// TWITTER_MIRRORS in order. Throws the last error if all fail.
async function parseTwitterFeed(parser, user) {
  let lastErr = null;
  for (const url of twitterFeedUrls(user)) {
    try {
      return await parser.parseURL(url);
    } catch (e) {
      lastErr = e;
    }
  }
  throw lastErr || new Error(`no Twitter mirror answered for ${user}`);
}

function die(msg, code = 3) {
  console.error(msg);
  process.exit(code);
}

// ---------------------------------------------------------------- classify
async function resolveYouTubeChannelId(urlPath) {
  let data;
  try {
    ({ data } = await axios.get(`https://www.youtube.com${urlPath}`, {
      headers: { 'User-Agent': UA },
      timeout: 30000,
      maxRedirects: 5,
    }));
  } catch (e) {
    throw new Error(`that YouTube channel page could not be loaded (${e.response?.status || e.message}) — the handle/name may not exist`);
  }
  const html = typeof data === 'string' ? data : '';
  let m = html.match(/<link rel="canonical" href="https:\/\/www\.youtube\.com\/channel\/(UC[\w-]{22})"/);
  if (m) return m[1];
  m = html.match(/"(?:channelId|externalId)":"(UC[\w-]{22})"/);
  if (m) return m[1];
  throw new Error('could not resolve a channel id from that YouTube page');
}

const TWITTER_RESERVED = ['home', 'explore', 'search', 'i', 'settings', 'messages', 'notifications', 'compose', 'intent', 'share', 'login', 'signup'];

function twitterClassify(user) {
  const clean = (user || '').replace(/^@/, '');
  if (!clean || TWITTER_RESERVED.includes(clean.toLowerCase())) die('that X/Twitter link is not a profile link');
  if (!/^[A-Za-z0-9_]{1,15}$/.test(clean)) die(`"${clean}" does not look like a Twitter username`);
  return {
    TYPE: 'twitter',
    CANONICAL: clean.toLowerCase(),
    ASGIVEN: clean,
    SOURCE: `https://x.com/${clean}`,
    SLUG: `twitter-${clean.toLowerCase()}`,
  };
}

async function classify(rawUrl) {
  let u = (rawUrl || '').trim();
  if (!u) die('empty link');
  // Raw handle with no URL at all: "@user" or bare "user" -> Twitter.
  if (/^@?[A-Za-z0-9_]{1,15}$/.test(u)) return twitterClassify(u);
  if (!/^https?:\/\//i.test(u)) u = 'https://' + u;
  let parsed;
  try {
    parsed = new URL(u);
  } catch {
    die(`not a valid URL: ${rawUrl}`);
  }
  const host = parsed.hostname.toLowerCase().replace(/^(www\.|m\.|mobile\.)/, '');
  const segs = parsed.pathname.split('/').filter(Boolean);

  // --- Telegram ---
  if (host === 't.me' || host === 'telegram.me') {
    let name = segs[0] === 's' ? segs[1] : segs[0];
    if (!name) die('that Telegram link has no channel name');
    if (name.startsWith('+') || name.toLowerCase() === 'joinchat')
      die('that is a private Telegram invite link — only public channel links (t.me/<name>) work');
    if (!/^[A-Za-z0-9_]{4,}$/.test(name)) die(`"${name}" does not look like a public Telegram channel name`);
    return {
      TYPE: 'telegram',
      CANONICAL: name.toLowerCase(),
      ASGIVEN: name,
      SOURCE: `https://t.me/${name}`,
      SLUG: `telegram-${name.toLowerCase()}`,
    };
  }

  // --- Twitter / X ---
  // Any subpath of a profile (/media, /with_replies, even a /status/<id>
  // tweet link) mints the AUTHOR's mirror: "paste any link from the
  // account" works. A leading @ on the handle segment is stripped.
  if (host === 'x.com' || host === 'twitter.com') {
    return twitterClassify(segs[0]);
  }

  // --- Twitter mirror profile link pasted directly ---
  if (TWITTER_MIRROR_HOSTS.includes(host)) {
    return twitterClassify(segs[0]);
  }

  // --- YouTube ---
  if (host === 'youtube.com') {
    if (segs[0] === 'channel' && /^UC[\w-]{22}$/.test(segs[1] || '')) {
      const id = segs[1];
      return { TYPE: 'youtube', CANONICAL: id, ASGIVEN: id, SOURCE: `https://www.youtube.com/channel/${id}`, SLUG: `youtube-${id.slice(2, 14).toLowerCase()}` };
    }
    if (segs[0] && segs[0].startsWith('@')) {
      const handle = segs[0];
      const id = await resolveYouTubeChannelId(`/${handle}`);
      return { TYPE: 'youtube', CANONICAL: id, ASGIVEN: id, SOURCE: `https://www.youtube.com/channel/${id}`, SLUG: `youtube-${handle.slice(1).toLowerCase()}` };
    }
    if ((segs[0] === 'c' || segs[0] === 'user') && segs[1]) {
      const id = await resolveYouTubeChannelId(`/${segs[0]}/${segs[1]}`);
      return { TYPE: 'youtube', CANONICAL: id, ASGIVEN: id, SOURCE: `https://www.youtube.com/channel/${id}`, SLUG: `youtube-${segs[1].toLowerCase()}` };
    }
    die('that YouTube link is not a channel link — send the channel link (youtube.com/channel/…, /@handle, /c/… or /user/…), not a video link');
  }
  if (host === 'youtu.be') die('that is a YouTube video link — send the channel link instead');

  die('unsupported link — supported: a Telegram channel (t.me/<name>), a Twitter/X profile (x.com/<user>, a mirror profile link, or a raw @handle), or a YouTube channel (youtube.com/channel/…, /@handle)');
}

// ------------------------------------------------------------ config utils
function readConfig(botDir) {
  return JSON.parse(fs.readFileSync(path.join(botDir, 'config.json'), 'utf8'));
}

function secretFromConfig(cfg) {
  if (cfg.private_key_hex) return Uint8Array.from(Buffer.from(cfg.private_key_hex, 'hex'));
  if (cfg.nsec) {
    const d = nip19.decode(cfg.nsec);
    if (d.type !== 'nsec') throw new Error('config nsec is not an nsec');
    return d.data;
  }
  throw new Error('config carries no key');
}

function relaysFromConfig(cfg) {
  return cfg.relay_urls || cfg.relays || [];
}

function npubOf(botDir) {
  const sk = secretFromConfig(readConfig(botDir));
  return nip19.npubEncode(getPublicKey(sk));
}

// -------------------------------------------------------------- scan-dups
function feedIdentity(feedUrl) {
  const tw = twitterHandleFromFeed(feedUrl);
  if (tw) return { type: 'twitter', canonical: tw.toLowerCase() };
  const m = feedUrl.match(/youtube\.com\/feeds\/videos\.xml\?channel_id=(UC[\w-]{22})/i);
  if (m) return { type: 'youtube', canonical: m[1] };
  return null;
}

function loadRegistry() {
  try {
    return JSON.parse(fs.readFileSync(REGISTRY_FILE, 'utf8'));
  } catch {
    return [];
  }
}

function scanDups(type, canonical) {
  const canon = type === 'youtube' ? canonical : canonical.toLowerCase();
  for (const e of loadRegistry()) {
    const ec = e.type === 'youtube' ? e.canonicalId : String(e.canonicalId).toLowerCase();
    if (e.type === type && ec === canon) return { slug: e.slug, botDir: path.join(BOTS_ROOT, e.slug) };
  }
  if (fs.existsSync(BOTS_ROOT)) {
    for (const dir of fs.readdirSync(BOTS_ROOT)) {
      const botDir = path.join(BOTS_ROOT, dir);
      let cfg;
      try {
        cfg = readConfig(botDir);
      } catch {
        continue;
      }
      if (type === 'telegram' && Array.isArray(cfg.channels)) {
        if (cfg.channels.some((c) => c.toLowerCase() === canon)) return { slug: dir, botDir };
      }
      if (Array.isArray(cfg.feeds)) {
        for (const f of cfg.feeds) {
          const id = feedIdentity(f);
          if (id && id.type === type && id.canonical === canon) return { slug: dir, botDir };
        }
      }
    }
  }
  return null;
}

// ------------------------------------------------------------------- seed
async function seed(botDir) {
  const cfg = readConfig(botDir);
  if (Array.isArray(cfg.channels)) {
    const ids = new Set();
    for (const channel of cfg.channels) {
      const { data } = await axios.get(`https://t.me/s/${channel}`, { headers: { 'User-Agent': UA }, timeout: 30000 });
      const $ = cheerio.load(data);
      $('.tgme_widget_message').each((_, el) => {
        const id = $(el).attr('data-post');
        if (id) ids.add(id);
      });
    }
    fs.writeFileSync(path.join(botDir, 'sent_posts.json'), JSON.stringify([...ids], null, 2));
    return ids.size;
  }
  if (Array.isArray(cfg.feeds)) {
    const parser = new Parser();
    const ids = [];
    const mirrorFeeds = Array.isArray(cfg.feed_mirrors) ? cfg.feed_mirrors : [];
    for (const feedUrl of cfg.feeds) {
      // A Twitter feed carries its ordered mirror fallbacks in
      // feed_mirrors: walk them until one parses — a dead or
      // rate-limited mirror at mint time must not roll back the create.
      const candidates = mirrorFeeds.includes(feedUrl) ? mirrorFeeds : [feedUrl];
      let feed = null;
      let lastErr = null;
      for (const url of candidates) {
        try {
          feed = await parser.parseURL(url);
          break;
        } catch (e) {
          lastErr = e;
        }
      }
      if (!feed) throw lastErr || new Error(`could not parse feed ${feedUrl}`);
      const isTwitter = !!twitterHandleFromFeed(feedUrl);
      for (const item of feed.items || []) {
        // Twitter items seed under the host-independent status-id key,
        // the same key form the RSS template dedupes on at runtime.
        const id = (isTwitter && twitterItemKey(item)) || item.guid || item.link || item.title;
        if (id) ids.push(id);
      }
    }
    const cache = { youtube: [], twitter: [], rss: [...new Set(ids)].slice(-1000) };
    fs.writeFileSync(path.join(botDir, 'cache.json'), JSON.stringify(cache, null, 2));
    return cache.rss.length;
  }
  throw new Error('config has neither channels nor feeds — cannot seed');
}

// ---------------------------------------------------------------- profile
async function fetchIdentity(type, cfg, asGiven) {
  if (type === 'telegram') {
    const channel = cfg.channels[0];
    const { data } = await axios.get(`https://t.me/s/${channel}`, { headers: { 'User-Agent': UA }, timeout: 30000 });
    const $ = cheerio.load(data);
    const name = ($('meta[property="og:title"]').attr('content') || channel).replace(/\s*[–—-]\s*Telegram\s*$/, '').trim();
    const avatar = $('meta[property="og:image"]').attr('content') || null;
    return { name, avatar, banner: null }; // Telegram channels have no banner art
  }
  if (type === 'twitter') {
    const user = asGiven;
    const parser = new Parser();
    const feed = await parseTwitterFeed(parser, user);
    const name = (feed.title || user).split(' / ')[0].trim() || user;
    const avatar = feed.image?.url || null;
    // Banner: no feed carries it, and the primary mirrors refuse
    // profile HTML (403/stub). nitter.mie.foundation serves the full
    // profile page, where the banner appears only as a proxied /pic/
    // URL — decodeURIComponent recovers the direct pbs URL, so the
    // Blossom re-host downloads the bytes from pbs itself. Best-effort
    // with one retry (mie rate-limits under burst): a missing banner
    // NEVER blocks a mint.
    let banner = null;
    for (let attempt = 0; attempt < 2 && !banner; attempt++) {
      try {
        const { data } = await axios.get(`${BANNER_MIRROR}/${user}`, { headers: { 'User-Agent': UA }, timeout: 20000 });
        const html = String(data);
        const direct = html.match(/https:\/\/pbs\.twimg\.com\/profile_banners\/[^\s"'\\]+/);
        if (direct) {
          banner = direct[0];
        } else {
          const proxied = html.match(/\/pic\/([^\s"'\\]*profile_banners[^\s"'\\]*)/);
          if (proxied) {
            const decoded = decodeURIComponent(proxied[1]);
            if (/^https:\/\/pbs\.twimg\.com\/profile_banners\//.test(decoded)) banner = decoded;
          }
        }
      } catch {}
      if (!banner && attempt === 0) await new Promise((r) => setTimeout(r, 3000));
    }
    return { name, avatar, banner };
  }
  if (type === 'youtube') {
    const channelId = asGiven;
    const page = await axios.get(`https://www.youtube.com/channel/${channelId}`, { headers: { 'User-Agent': UA }, timeout: 30000 });
    const html = String(page.data);
    const $ = cheerio.load(html);
    let name = $('meta[property="og:title"]').attr('content') || null;
    const avatar = $('meta[property="og:image"]').attr('content') || null;
    let banner = null;
    const bm = html.match(/"banner":\{"thumbnails":\[(.*?)\]\}/s);
    if (bm) {
      const urls = [...bm[1].matchAll(/"url":"([^"]+)"/g)].map((x) => x[1].replace(/\\u0026/g, '&'));
      if (urls.length) banner = urls[urls.length - 1];
    }
    if (!banner) {
      // Current channel pages carry the banner as a wide yt3 URL (w2560-fcrop…).
      const wm = html.match(/https:\/\/yt3\.googleusercontent\.com\/[^\s"'\\]+w2560[^\s"'\\]*/);
      if (wm) banner = wm[0].replace(/\\u0026/g, '&');
    }
    if (!name) {
      try {
        const parser = new Parser();
        const feed = await parser.parseURL(`https://www.youtube.com/feeds/videos.xml?channel_id=${channelId}`);
        name = feed.title || channelId;
      } catch {
        name = channelId;
      }
    }
    return { name, avatar, banner };
  }
  throw new Error(`unknown type ${type}`);
}

async function publishToRelay(url, event, timeoutMs = 12000) {
  let relay;
  try {
    relay = await Promise.race([
      Relay.connect(url),
      new Promise((_, rej) => setTimeout(() => rej(new Error('connect timeout')), timeoutMs)),
    ]);
    await Promise.race([
      relay.publish(event),
      new Promise((_, rej) => setTimeout(() => rej(new Error('publish timeout')), timeoutMs)),
    ]);
    console.log(`  published -> ${url}`);
    return true;
  } catch (e) {
    console.log(`  FAILED -> ${url}: ${e.message || e}`);
    return false;
  } finally {
    try { if (relay) relay.close(); } catch {}
  }
}

async function profile(botDir, sourceUrl, dry) {
  const cfg = readConfig(botDir);
  const type = Array.isArray(cfg.channels) ? 'telegram' : cfg.feeds?.[0] && twitterHandleFromFeed(cfg.feeds[0]) ? 'twitter' : 'youtube';
  const asGivenRaw =
    type === 'telegram'
      ? cfg.channels[0]
      : type === 'twitter'
        ? twitterHandleFromFeed(cfg.feeds[0])
        : feedIdentity(cfg.feeds[0]).canonical;
  const sk = secretFromConfig(cfg);
  const relays = relaysFromConfig(cfg);
  const ident = await fetchIdentity(type, cfg, asGivenRaw);
  const content = {
    name: ident.name,
    about: `Unofficial mirror of ${sourceUrl} — posts are mirrored automatically from the original source.`,
  };
  let picture = false;
  let banner = false;
  if (ident.avatar) {
    try {
      content.picture = await rehostMedia(ident.avatar, sk, { blossomServer: cfg.blossom_server_url || BLOSSOM });
      picture = true;
    } catch (e) {
      console.error(`profile: avatar rehost failed: ${e.message}`);
    }
  }
  if (ident.banner) {
    try {
      content.banner = await rehostMedia(ident.banner, sk, { blossomServer: cfg.blossom_server_url || BLOSSOM });
      banner = true;
    } catch (e) {
      console.error(`profile: banner rehost failed: ${e.message}`);
    }
  }
  const event = finalizeEvent(
    { kind: 0, created_at: Math.floor(Date.now() / 1000), tags: [], content: JSON.stringify(content) },
    sk
  );
  let published = 0;
  if (!dry) {
    // Per-relay publish — the profile-publish.js pattern the fleet
    // profiles were published with. SimplePool sinks on one sick relay
    // (a blackholed relay stalls the whole pool publish); per-relay
    // connect/publish are raced individually instead.
    for (const r of relays) {
      if (await publishToRelay(r, event)) published++;
    }
  }
  return { name: ident.name, picture, banner, published, dry: !!dry };
}

// -------------------------------------------------------------------- main
async function main() {
  const [cmd, ...args] = process.argv.slice(2);
  switch (cmd) {
    case 'classify': {
      const r = await classify(args[0]);
      for (const [k, v] of Object.entries(r)) console.log(`${k}=${v}`);
      break;
    }
    case 'scan-dups': {
      const hit = scanDups(args[0], args[1]);
      if (hit) {
        let npub = 'unknown';
        try {
          npub = npubOf(hit.botDir);
        } catch {}
        console.log(`EXISTS slug=${hit.slug} npub=${npub} link=https://njump.me/${npub}`);
        process.exit(0);
      }
      process.exit(1);
    }
    case 'create-config': {
      const [botDir, type, canonical, asGiven] = args;
      const sk = generateSecretKey();
      const npub = nip19.npubEncode(getPublicKey(sk));
      let cfg;
      if (type === 'telegram') {
        cfg = {
          private_key_hex: Buffer.from(sk).toString('hex'),
          channels: [asGiven],
          blossom_server_url: BLOSSOM,
          relay_urls: TELEGRAM_RELAYS,
        };
      } else {
        const feed =
          type === 'twitter'
            ? twitterFeedUrls(asGiven)[0]
            : `https://www.youtube.com/feeds/videos.xml?channel_id=${canonical}`;
        cfg = { relays: RSS_RELAYS, feeds: [feed], nsec: nip19.nsecEncode(sk), blossom_server_url: BLOSSOM };
        // Ordered mirror fallbacks for the template's per-cycle walk.
        // Deliberately NOT extra feeds[] entries: feeds are processed
        // independently and would double-post.
        if (type === 'twitter') cfg.feed_mirrors = twitterFeedUrls(asGiven);
      }
      fs.writeFileSync(path.join(botDir, 'config.json'), JSON.stringify(cfg, null, 2), { mode: 0o600 });
      fs.chmodSync(path.join(botDir, 'config.json'), 0o600);
      console.log(`NPUB=${npub}`);
      break;
    }
    case 'seed': {
      const n = await seed(args[0]);
      console.log(`SEEDED=${n}`);
      break;
    }
    case 'profile': {
      const dry = args.includes('--dry');
      const r = await profile(args[0], args[1], dry);
      console.log(`PROFILE=${JSON.stringify(r)}`);
      break;
    }
    case 'npub': {
      console.log(npubOf(args[0]));
      break;
    }
    case 'registry-add': {
      const [slug, type, canonical, source, npub] = args;
      const reg = loadRegistry().filter((e) => e.slug !== slug);
      reg.push({ slug, type, canonicalId: canonical, source, npub, createdAt: new Date().toISOString() });
      fs.writeFileSync(REGISTRY_FILE, JSON.stringify(reg, null, 2));
      break;
    }
    case 'registry-remove': {
      const reg = loadRegistry().filter((e) => e.slug !== args[0]);
      fs.writeFileSync(REGISTRY_FILE, JSON.stringify(reg, null, 2));
      break;
    }
    case 'list-data': {
      if (!fs.existsSync(BOTS_ROOT)) break;
      for (const dir of fs.readdirSync(BOTS_ROOT).sort()) {
        const botDir = path.join(BOTS_ROOT, dir);
        let cfg;
        try {
          cfg = readConfig(botDir);
        } catch {
          continue;
        }
        const type = Array.isArray(cfg.channels) ? 'telegram' : 'rss';
        const source = Array.isArray(cfg.channels) ? `https://t.me/${cfg.channels[0]}` : (cfg.feeds || [])[0] || '';
        let npub = 'unknown';
        try {
          npub = npubOf(botDir);
        } catch {}
        console.log(`${dir}\t${type}\t${source}\t${npub}`);
      }
      break;
    }
    default:
      die(`unknown factory.js command: ${cmd}`, 64);
  }
}

main().catch((e) => die(`factory.js ${process.argv[2] || ''} failed: ${e.message}`, 1));
