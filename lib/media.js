// media.js — shared media pipeline for Ekho (profile step).
//
// HARD RULE: media never persists on the host.
// Every rehost is: download to a fresh per-item temp dir -> upload to
// Blossom -> return the hosted URL -> temp dir deleted in a `finally`,
// on success AND on failure. Nothing is ever written to a bot folder.
const fs = require('fs');
const os = require('os');
const path = require('path');
const crypto = require('crypto');
const { pipeline, Transform } = require('stream');
const { promisify } = require('util');
const pipe = promisify(pipeline);
const axios = require('axios');
const { finalizeEvent } = require('nostr-tools');

const UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36';
const DEFAULT_MAX_BYTES = 100 * 1024 * 1024; // 100 MB
const DEFAULT_BLOSSOM = 'https://blossom.primal.net';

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

async function uploadToBlossom(filePath, contentType, secretKeyBytes, blossomServer) {
  const fileBuffer = fs.readFileSync(filePath);
  const sha256Hash = crypto.createHash('sha256').update(fileBuffer).digest('hex');
  const uploadUrl = `${blossomServer}/upload`;
  // Blossom auth is BUD-01: kind 24242 with t/x/expiration tags.
  const authEvent = finalizeEvent(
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
    secretKeyBytes
  );
  const encodedAuth = Buffer.from(JSON.stringify(authEvent)).toString('base64');
  const response = await axios.put(uploadUrl, fileBuffer, {
    headers: { Authorization: `Nostr ${encodedAuth}`, 'Content-Type': contentType },
    timeout: 180000,
    maxBodyLength: Infinity,
    maxContentLength: Infinity,
  });
  const url =
    response.data?.url ||
    response.data?.nip98_url ||
    (response.data?.sha256 ? `${blossomServer}/${response.data.sha256}` : null);
  if (!url) throw new Error('Blossom response carried no URL');
  return url;
}

// Download `mediaUrl`, re-host it on Blossom signed by `secretKeyBytes`,
// return the hosted URL. Throws on any failure (oversize included).
// The temp file is ALWAYS deleted before this returns or throws.
async function rehostMedia(mediaUrl, secretKeyBytes, opts = {}) {
  const maxBytes = opts.maxBytes || DEFAULT_MAX_BYTES;
  const blossomServer = opts.blossomServer || DEFAULT_BLOSSOM;
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'botmedia-'));
  try {
    const file = path.join(dir, 'media');
    const { contentType } = await downloadToFile(mediaUrl, file, maxBytes);
    return await uploadToBlossom(file, contentType, secretKeyBytes, blossomServer);
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
}

module.exports = { rehostMedia, downloadToFile, uploadToBlossom, DEFAULT_MAX_BYTES, DEFAULT_BLOSSOM, UA };
