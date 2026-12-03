// rss-to-nostr — factory template (media-fixed).
//
// Polls RSS feeds (Twitter via Nitter mirrors — ordered per-cycle
// fallback from the bot config's feed_mirrors, primary
// shitter.thepixora.com; YouTube via the channel videos.xml feed)
// and mirrors new items to
// Nostr. Media behaviour: pictures/videos carried
// by a feed item are re-hosted on Blossom and attached to the note so
// they render; for YouTube the video stays a link and its THUMBNAIL is
// attached. Media NEVER persists on this host: each item is downloaded
// to a fresh temp dir, uploaded, posted, and the temp dir is deleted
// in a `finally` — on success and on failure. If re-hosting fails or
// the file is oversized, the note still posts as title + link.
import fs from 'fs';
import os from 'os';
import path from 'path';
import crypto from 'crypto';
import { pipeline, Transform, Readable } from 'stream';
import { promisify } from 'util';
import { pathToFileURL } from 'url';
import Parser from 'rss-parser';
import { SimplePool, nip19 } from 'nostr-tools';
import { finalizeEvent } from 'nostr-tools/pure';
import WebSocket from 'ws';
globalThis.WebSocket = WebSocket; // Node's built-in WebSocket can kill the process when a relay connection fails; the ws package fails gracefully.

const pipe = promisify(pipeline);
const CONFIG_FILE = './config.json';
const CACHE_FILE = './cache.json';

const POSTS_LOG_FILE = './posts.log';
// Durable per-post record: one line per post that at
// least one relay accepted -- ISO time, nostr event id, source item id,
// number of relays that accepted. Append-only; dedupe cache is untouched.
function logPost(sourceId, eventId, relaysOk) {
  try {
    fs.appendFileSync(POSTS_LOG_FILE, `${new Date().toISOString()}\t${eventId}\t${sourceId}\trelays=${relaysOk}\n`);
  } catch (err) {
    console.error('Error writing posts.log:', err.message);
  }
}

const MAX_MEDIA_BYTES = 100 * 1024 * 1024;
const MAX_MEDIA_PER_ITEM = 4;

// --- MEDIA EXTRACTION (pure) ---
export function extractFeedMedia(item) {
  const html = item.content || item['content:encoded'] || '';
  const urls = [];
  const re = /<(?:img|video|source)[^>]+src=["']([^"']+)["']/gi;
  let m;
  while ((m = re.exec(html)) !== null) {
    const u = m[1];
    if (/emoji|twemoji/i.test(u)) continue; // inline emoji are not post media
    if (!/^https?:\/\//i.test(u)) continue;
    if (!/(pbs\.twimg\.com|video\.twimg\.com|\.(?:jpe?g|png|webp|gif|mp4)(?:\?|$))/i.test(u)) continue;
    if (!urls.includes(u)) urls.push(u);
  }
  return urls.slice(0, MAX_MEDIA_PER_ITEM);
}

export function youtubeVideoId(item) {
  const guid = item.guid || '';
  if (guid.startsWith('yt:video:')) return guid.slice('yt:video:'.length);
  const m = (item.link || '').match(/[?&]v=([\w-]{6,})/);
  return m ? m[1] : null;
}

// --- TWITTER DEDUPE KEY ---
// A Twitter item's guid/link host changes with whichever mirror served
// it (shitter vs netbub vs ...), so keying on guid/link would re-post
// the whole backlog the first cycle after a mirror switch. The numeric
// status id is host-independent. MUST match the key factory.js writes
// at seed time (lib/factory.js twitterItemKey). Non-Twitter items fall
// back to the historical guid||link||title key, unchanged.
export function twitterStatusKey(item) {
  if (!item) return null;
  // Mirrors disagree on guid form (bare numeric id vs .../status/<id>
  // URL, in guid or link) — normalize both to tw:<id>.
  for (const v of [item.guid, item.link]) {
    if (!v) continue;
    const s = String(v);
    const m = s.match(/status\/(\d+)/) || s.match(/^\s*(\d{6,})\s*$/);
    if (m) return `tw:${m[1]}`;
  }
  return null;
}

export function dedupeKey(item, isTwitter = false) {
  return (isTwitter && twitterStatusKey(item)) || item.guid || item.link || item.title;
}

// --- MEDIA PIPELINE (download -> Blossom -> URL; temp always deleted) ---
async function downloadToFile(url, destPath, maxBytes) {
  const res = await fetch(url, { headers: { 'User-Agent': 'Mozilla/5.0' }, redirect: 'follow' });
  if (!res.ok) throw new Error(`download HTTP ${res.status}`);
  let bytes = 0;
  const counter = new Transform({
    transform(chunk, _enc, cb) {
      bytes += chunk.length;
      if (bytes > maxBytes) cb(new Error(`media exceeds max size (${maxBytes} bytes)`));
      else cb(null, chunk);
    },
  });
  await pipe(Readable.fromWeb(res.body), counter, fs.createWriteStream(destPath));
  return { bytes, contentType: res.headers.get('content-type') || 'application/octet-stream' };
}

async function uploadToBlossom(filePath, contentType, secretKey, blossomServer) {
  const fileBuffer = fs.readFileSync(filePath);
  const sha256Hash = crypto.createHash('sha256').update(fileBuffer).digest('hex');
  const uploadUrl = `${blossomServer}/upload`;
  // Blossom auth is BUD-01: kind 24242 with t/x/expiration tags.
  const signedAuthEvent = finalizeEvent(
    {
      kind: 24242,
      created_at: Math.floor(Date.now() / 1000),
      tags: [
        ['t', 'upload'],
        ['x', sha256Hash],
        ['expiration', String(Math.floor(Date.now() / 1000) + 3600)],
      ],
      content: 'Upload',
    },
    secretKey
  );
  const encodedAuth = Buffer.from(JSON.stringify(signedAuthEvent)).toString('base64');
  const res = await fetch(uploadUrl, {
    method: 'PUT',
    headers: { Authorization: `Nostr ${encodedAuth}`, 'Content-Type': contentType },
    body: fileBuffer,
  });
  if (!res.ok) throw new Error(`Blossom upload HTTP ${res.status}`);
  const data = await res.json().catch(() => ({}));
  const url = data?.url || data?.nip98_url || (data?.sha256 ? `${blossomServer}/${data.sha256}` : null);
  if (!url) throw new Error('Blossom response carried no URL');
  return url;
}

async function rehostMedia(mediaUrl, secretKey, blossomServer) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'rssmedia-'));
  try {
    const file = path.join(dir, 'media');
    const { contentType } = await downloadToFile(mediaUrl, file, MAX_MEDIA_BYTES);
    return await uploadToBlossom(file, contentType, secretKey, blossomServer);
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
}

// --- CONFIG ---
function loadConfig() {
  if (!fs.existsSync(CONFIG_FILE)) {
    console.error(`Error: ${CONFIG_FILE} not found.`);
    process.exit(1);
  }
  let config;
  try {
    config = JSON.parse(fs.readFileSync(CONFIG_FILE, 'utf8'));
  } catch (err) {
    console.error('Error parsing config.json:', err.message);
    process.exit(1);
  }
  if (!Array.isArray(config.relays) || config.relays.length === 0) {
    console.error('Error: config.json must contain a non-empty "relays" array.');
    process.exit(1);
  }
  if (!Array.isArray(config.feeds) || config.feeds.length === 0) {
    console.error('Error: config.json must contain a non-empty "feeds" array.');
    process.exit(1);
  }
  let secretKey;
  try {
    const decoded = nip19.decode(config.nsec);
    if (decoded.type !== 'nsec') throw new Error('Provided key is not a valid nsec key type.');
    secretKey = decoded.data;
  } catch (err) {
    console.error('Invalid nsec key in config.json:', err.message);
    process.exit(1);
  }
  return { config, secretKey };
}

// --- MAIN ---
async function main() {
  try {
    if (!globalThis.WebSocket) {
      const wsMod = await import('ws').catch(() => null);
      if (wsMod) globalThis.WebSocket = wsMod.default;
    }
  } catch {}

  const { config, secretKey } = loadConfig();
  const blossomServer = config.blossom_server_url || 'https://blossom.primal.net';

  // Ensure posts.log exists from birth (logPost otherwise creates it
  // lazily on the first accepted post, which can be hours away).
  try {
    fs.appendFileSync(POSTS_LOG_FILE, '');
  } catch {}

  let cacheData = { youtube: [], twitter: [], rss: [] };
  if (fs.existsSync(CACHE_FILE)) {
    try {
      const rawCache = JSON.parse(fs.readFileSync(CACHE_FILE, 'utf8'));
      cacheData = {
        youtube: Array.isArray(rawCache.youtube) ? rawCache.youtube : [],
        twitter: Array.isArray(rawCache.twitter) ? rawCache.twitter : [],
        rss: Array.isArray(rawCache.rss) ? rawCache.rss : [],
      };
    } catch (err) {
      console.warn('Warning: Could not read cache file properly, starting fresh for rss cache.');
    }
  }
  const postedItems = new Set(cacheData.rss);

  function saveCache() {
    try {
      cacheData.rss = Array.from(postedItems).slice(-1000);
      fs.writeFileSync(CACHE_FILE, JSON.stringify(cacheData, null, 2));
    } catch (err) {
      console.error('Error saving cache file:', err.message);
    }
  }

  const parser = new Parser();
  const pool = new SimplePool({ websocketImplementation: WebSocket }); // ws impl or a failed relay connection crashes the process via the native WebSocket (RangeError)

// Relay-fault guard: a relay that hangs mid-connect makes
// nostr-tools throw out of a timer callback (unhandled ws 'error':
// "closed before the connection was established") — a blackholing
// relay has killed a bot on its first publish this way. One relay's
// bad day must never kill this bot.
process.on('uncaughtException', (err) => {
  console.error('Swallowed uncaught exception (relay fault?):', (err && err.message) || err);
});

  async function processFeeds() {
    console.log(`[${new Date().toISOString()}] Checking RSS feeds for new items...`);

    const mirrorFeeds = Array.isArray(config.feed_mirrors) ? config.feed_mirrors : [];
    for (const feedUrl of config.feeds) {
      try {
        // Twitter feeds carry ordered mirror fallbacks in feed_mirrors:
        // walk them until one parses and poll only that winner this
        // cycle. (Putting all mirrors in feeds[] instead would process
        // each as an independent feed and double-post everything.)
        const groupIsTwitter = mirrorFeeds.includes(feedUrl);
        const candidates = groupIsTwitter ? mirrorFeeds : [feedUrl];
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
        if (!feed) throw lastErr || new Error('no feed source answered');
        if (!feed.items) continue;

        const items = feed.items.reverse(); // oldest new items first

        for (const item of items) {
          const uniqueId = dedupeKey(item, groupIsTwitter);
          if (!uniqueId || postedItems.has(uniqueId)) continue;

          const title = item.title || 'Untitled Post';
          const link = item.link || '';
          let content = `${title}\n\n${link}`.trim();

          // Media: feed-carried pictures/videos; YouTube gets its thumbnail.
          let mediaUrls = extractFeedMedia(item);
          const ytId = youtubeVideoId(item);
          if (ytId) mediaUrls = [`https://i.ytimg.com/vi/${ytId}/hqdefault.jpg`];
          let attached = 0;
          for (const mu of mediaUrls) {
            try {
              const hosted = await rehostMedia(mu, secretKey, blossomServer);
              content = `${content}\n\n${hosted}`;
              attached++;
            } catch (e) {
              console.error(`Media rehost failed for "${title}": ${e.message}`);
            }
          }
          if (mediaUrls.length && !attached) {
            console.log(`Media could not be re-hosted for "${title}"; posting title + link only.`);
          }

          let signedEvent;
          try {
            signedEvent = finalizeEvent(
              { kind: 1, created_at: Math.floor(Date.now() / 1000), tags: [], content: content },
              secretKey
            );
          } catch (signErr) {
            console.error(`Failed to sign item "${title}":`, signErr.message);
            continue;
          }

          console.log(`Publishing to relays: "${title}" (media attached: ${attached})`);
          try {
            const pubs = pool.publish(config.relays, signedEvent);
            const results = await Promise.race([
              Promise.allSettled(pubs),
              new Promise((resolve) => setTimeout(() => resolve(null), 25000)),
            ]);
            const okCount = results ? results.filter((r) => r.status === 'fulfilled').length : 0;
            if (okCount > 0) {
              console.log(`Published "${title}" to ${okCount} relay(s).`);
              logPost(uniqueId, signedEvent.id, okCount);
              postedItems.add(uniqueId);
              saveCache();
            } else {
              console.error(`No relay accepted "${title}"; leaving it unmarked for the next cycle.`);
            }
          } catch (pubErr) {
            console.error(`Failed to publish item "${title}":`, pubErr.message || pubErr);
          }
        }
      } catch (feedErr) {
        console.error(`Error parsing feed ${feedUrl}:`, feedErr.message);
      }
    }

    console.log('Finished feed check cycle.');
  }

  // Run immediately on start, then schedule to check every 30 minutes
  processFeeds().catch(function (e) {
    console.error(e);
  });
  setInterval(() => {
    processFeeds().catch((err) => console.error('Unhandled error in interval execution:', err));
  }, 30 * 60 * 1000);
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main();
}
