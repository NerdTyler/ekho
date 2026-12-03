global.WebSocket = require('ws'); // MUST be set before nostr-tools loads: Node's built-in WebSocket can kill the process when a relay connection fails; the ws package fails gracefully.
// telegram-nostr-bridge — factory template (media-fixed).
//
// Mirrors a public Telegram channel (t.me/s/<name> scrape) to Nostr.
// Media behaviour: photos AND videos are re-hosted
// on Blossom and attached to the note so they render. Media NEVER
// persists on this host: each item is downloaded to a fresh temp dir,
// uploaded, posted, and the temp dir is deleted in a `finally` — on
// success and on failure. If re-hosting fails or the file is oversized,
// the note still posts as text + the original post link.
const fs = require('fs');
const os = require('os');
const path = require('path');
const crypto = require('crypto');
const { pipeline, Transform } = require('stream');
const { promisify } = require('util');
const pipe = promisify(pipeline);
const axios = require('axios');
const cheerio = require('cheerio');
const { finalizeEvent, getPublicKey } = require('nostr-tools');
const { Relay } = require('nostr-tools/relay');

// Relay-fault guard: a relay that hangs mid-connect makes
// nostr-tools throw out of a timer callback (unhandled ws 'error':
// "closed before the connection was established") — a blackholing
// relay has killed a bot on its first publish this way. One relay's
// bad day must never kill this bot.
process.on('uncaughtException', (err) => {
  console.error('Swallowed uncaught exception (relay fault?):', (err && err.message) || err);
});

try {
  if (!globalThis.WebSocket) globalThis.WebSocket = require('ws');
} catch {}

const UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36';

// --- LOAD CONFIGURATION FROM CONFIG.JSON ---
const CONFIG_FILE = path.join(__dirname, 'config.json');
let config = {};
try {
  config = JSON.parse(fs.readFileSync(CONFIG_FILE, 'utf8'));
} catch (err) {
  console.error('Error reading config.json:', err.message);
  process.exit(1);
}

const PRIVATE_KEY_HEX = config.private_key_hex;
const CHANNELS = config.channels || [];
const BLOSSOM_SERVER_URL = config.blossom_server_url || 'https://blossom.primal.net';
const RELAY_URLS = config.relay_urls || [];
const MAX_MEDIA_BYTES = config.media_max_bytes || 100 * 1024 * 1024;
const PRIV_KEY_BYTES = PRIVATE_KEY_HEX ? Uint8Array.from(Buffer.from(PRIVATE_KEY_HEX, 'hex')) : null;

const STATE_FILE = path.join(__dirname, 'sent_posts.json');

const POSTS_LOG_FILE = path.join(__dirname, 'posts.log');
// Durable per-post record: one line per post that at
// least one relay accepted -- ISO time, nostr event id, source post id,
// number of relays that accepted. Append-only; dedupe state is untouched.
function logPost(sourceId, eventId, relaysOk) {
    try {
        fs.appendFileSync(POSTS_LOG_FILE, `${new Date().toISOString()}\t${eventId}\t${sourceId}\trelays=${relaysOk}\n`);
    } catch (err) {
        console.error('Error writing posts.log:', err.message);
    }
}


// --- LOAD PERSISTENT STATE ---
let sentPosts = new Set();
if (fs.existsSync(STATE_FILE)) {
  try {
    const parsedData = JSON.parse(fs.readFileSync(STATE_FILE, 'utf8'));
    if (Array.isArray(parsedData)) {
      sentPosts = new Set(parsedData);
      console.log(`Loaded ${sentPosts.size} previously sent posts from disk.`);
    }
  } catch (err) {
    console.error('Error reading state file, starting with empty set:', err.message);
  }
}

function saveState() {
  try {
    fs.writeFileSync(STATE_FILE, JSON.stringify(Array.from(sentPosts), null, 2));
  } catch (err) {
    console.error('Error saving state file:', err.message);
  }
}

// --- MEDIA PIPELINE (download -> Blossom -> URL; temp always deleted) ---
async function downloadToFile(url, destPath, maxBytes) {
  const res = await axios.get(url, {
    responseType: 'stream',
    headers: { 'User-Agent': UA },
    timeout: 120000,
    maxRedirects: 5,
  });
  let bytes = 0;
  const counter = new Transform({
    transform(chunk, _enc, cb) {
      bytes += chunk.length;
      if (bytes > maxBytes) cb(new Error(`media exceeds max size (${maxBytes} bytes)`));
      else cb(null, chunk);
    },
  });
  await pipe(res.data, counter, fs.createWriteStream(destPath));
  return { bytes, contentType: res.headers['content-type'] || 'application/octet-stream' };
}

async function uploadToBlossom(filePath, contentType) {
  const fileBuffer = fs.readFileSync(filePath);
  const sha256Hash = crypto.createHash('sha256').update(fileBuffer).digest('hex');
  const uploadUrl = `${BLOSSOM_SERVER_URL}/upload`;
  // Blossom auth is BUD-01: kind 24242 with t/x/expiration tags.
  // (The old fleet code used a NIP-98 kind-27235 event — blossom.primal.net
  // rejects it with "wrong kind in auth event", one of the two reasons the
  // fleet's photo uploads never landed.)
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
    PRIV_KEY_BYTES
  );
  const encodedAuth = Buffer.from(JSON.stringify(signedAuthEvent)).toString('base64');
  const response = await axios.put(uploadUrl, fileBuffer, {
    headers: { Authorization: `Nostr ${encodedAuth}`, 'Content-Type': contentType },
    timeout: 180000,
    maxBodyLength: Infinity,
    maxContentLength: Infinity,
  });
  const uploadedUrl =
    response.data?.url ||
    response.data?.nip98_url ||
    (response.data?.sha256 ? `${BLOSSOM_SERVER_URL}/${response.data.sha256}` : null);
  if (!uploadedUrl) throw new Error('Blossom response carried no URL');
  return uploadedUrl;
}

async function rehostMedia(mediaUrl) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'tgmedia-'));
  try {
    const file = path.join(dir, 'media');
    const { contentType } = await downloadToFile(mediaUrl, file, MAX_MEDIA_BYTES);
    return await uploadToBlossom(file, contentType);
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
}

// --- EXTRACTION (pure; unit-testable) ---
function bgUrl(style) {
  if (!style) return null;
  const m = style.match(/url\(['"]?(.*?)['"]?\)/);
  return m ? m[1] : null;
}

function extractPhotoUrls($, el) {
  const urls = [];
  // Current markup: the image lives on the _photo_wrap anchor's background.
  $(el)
    .find('.tgme_widget_message_photo_wrap')
    .each((_, w) => {
      const u = bgUrl($(w).attr('style'));
      if (u) urls.push(u);
    });
  // Legacy fallbacks.
  if (!urls.length) {
    $(el)
      .find('.tgme_widget_message_photo')
      .each((_, w) => {
        const u = bgUrl($(w).attr('style'));
        if (u) urls.push(u);
      });
  }
  if (!urls.length) {
    $(el)
      .find('.tgme_widget_message_photo img, .tgme_widget_message_photo_wrap img, .tgme_widget_message_inline_photo img')
      .each((_, im) => {
        const s = $(im).attr('src');
        if (s) urls.push(s);
      });
  }
  return [...new Set(urls)];
}

function extractVideoPostUrl($, el) {
  const player = $(el).find('.tgme_widget_message_video_player').first();
  if (!player.length) return null;
  return player.attr('href') || null;
}

function extractVideoThumbUrl($, el) {
  let thumb = null;
  $(el)
    .find('[class*="video_thumb"], .tgme_widget_message_video_wrap')
    .each((_, w) => {
      if (!thumb) thumb = bgUrl($(w).attr('style'));
    });
  return thumb;
}

// The /s/ page carries no video file URL; the embed post page does
// (<video src="https://cdn….telesco.pe/file/….mp4?token=…">).
async function resolveTelegramVideo(postUrl) {
  const embedUrl = postUrl.includes('?') ? `${postUrl}&embed=1` : `${postUrl}?embed=1`;
  const { data } = await axios.get(embedUrl, { headers: { 'User-Agent': UA }, timeout: 30000 });
  const $ = cheerio.load(data);
  return $('video').attr('src') || $('meta[property="og:video"]').attr('content') || null;
}

// --- MAIN CYCLE ---
async function checkTelegramAndPost() {
  let stateChanged = false;

  for (const channelName of CHANNELS) {
    try {
      console.log(`\nChecking Telegram channel: ${channelName}...`);
      const url = `https://t.me/s/${channelName}`;
      const { data } = await axios.get(url, { headers: { 'User-Agent': UA } });
      const $ = cheerio.load(data);
      const messages = $('.tgme_widget_message');

      for (let i = 0; i < messages.length; i++) {
        const el = messages[i];
        const postId = $(el).attr('data-post');
        if (!postId || sentPosts.has(postId)) continue;

        try {
          const textContent = $(el).find('.tgme_widget_message_text').text().trim();
          const photoUrls = extractPhotoUrls($, el);
          const videoPostUrl = extractVideoPostUrl($, el);

          const hosted = [];
          for (const u of photoUrls) {
            try {
              hosted.push(await rehostMedia(u));
            } catch (e) {
              console.error(`Photo rehost failed for ${postId}: ${e.message}`);
            }
          }
          if (videoPostUrl) {
            let videoHosted = null;
            try {
              const videoUrl = await resolveTelegramVideo(videoPostUrl);
              if (videoUrl) videoHosted = await rehostMedia(videoUrl);
            } catch (e) {
              console.error(`Video rehost failed for ${postId}: ${e.message}`);
            }
            if (videoHosted) {
              hosted.push(videoHosted);
            } else {
              // Fall back to the video's poster image so the note still shows something.
              const thumb = extractVideoThumbUrl($, el);
              if (thumb) {
                try {
                  hosted.push(await rehostMedia(thumb));
                } catch (e) {
                  console.error(`Video thumb rehost failed for ${postId}: ${e.message}`);
                }
              }
            }
          }

          const hadMedia = photoUrls.length > 0 || !!videoPostUrl;
          let finalMessage = textContent;
          for (const h of hosted) finalMessage = finalMessage ? `${finalMessage}\n\n${h}` : h;
          if (hadMedia && hosted.length === 0) {
            const link = `https://t.me/${postId}`;
            finalMessage = finalMessage ? `${finalMessage}\n\n${link}` : link;
            console.log(`Media could not be re-hosted for ${postId}; posting text + source link.`);
          }

          if (finalMessage) {
            console.log(`New post in ${channelName} (${postId}) — publishing (media attached: ${hosted.length}).`);
            await publishToNostr(finalMessage, postId);
          }
          sentPosts.add(postId);
          stateChanged = true;
        } catch (msgErr) {
          console.error(`Error processing message ${postId} in ${channelName}:`, msgErr.message);
          sentPosts.add(postId); // never let one bad message wedge the channel
          stateChanged = true;
        }
      }
    } catch (error) {
      console.error(`Error fetching Telegram channel (${channelName}):`, error.message);
    }
  }

  if (stateChanged) saveState();
}

async function publishToNostr(text, sourceId) {
  try {
    if (!PRIV_KEY_BYTES) {
      console.error('Error: Please provide your private key in HEX format inside config.json.');
      return;
    }
    const signedEvent = finalizeEvent(
      { kind: 1, created_at: Math.floor(Date.now() / 1000), tags: [], content: text },
      PRIV_KEY_BYTES
    );
    let relaysOk = 0;
    for (const url of RELAY_URLS) {
      let published = false;
      for (let attempt = 1; attempt <= 2 && !published; attempt++) {
        let relay;
        try {
          relay = await Relay.connect(url);
          relay.publishTimeout = 20000;
          await relay.publish(signedEvent);
          console.log(`Successfully published to: ${relay.url}`);
          published = true;
          relaysOk++;
        } catch (err) {
          console.error(`Failed to publish to ${url} (attempt ${attempt}):`, err.message || err);
          if (attempt < 2) {
            await new Promise((resolve) => setTimeout(resolve, 2000));
          }
        } finally {
          if (relay) relay.close();
        }
      }
    }
    if (relaysOk > 0) {
      logPost(sourceId || '', signedEvent.id, relaysOk);
    }
  } catch (err) {
    console.error('Failed to prepare Nostr event:', err);
  }
}

if (require.main === module) {
  // Run immediately on start, then every 5 minutes
  checkTelegramAndPost().catch(function (e) {
    console.error(e);
  });
  setInterval(function () {
    checkTelegramAndPost().catch(function (e) {
      console.error(e);
    });
  }, 5 * 60 * 1000);
}

module.exports = { extractPhotoUrls, extractVideoPostUrl, extractVideoThumbUrl, resolveTelegramVideo };
