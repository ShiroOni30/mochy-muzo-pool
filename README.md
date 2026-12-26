# Muzo Pool (Personal) for Mochy Music

A personal `.mochypck` audio source pack for [Mochy Music](https://github.com/realidkroo/Mochy-Music) powered by your private Cloudflare Worker Muzo Pool proxy.

## Features

- **Zero Raw API Keys in Client**: Connects to your Cloudflare Worker URL (`https://.../k/<your-secret>`) so your 8-key `MUZO_API_KEY` pool stays server-side.
- **Direct `videoId` Fast-Path**: Calls `/api/v1/stream?id=<videoId>` directly with 4-mirror CDN failover and zero-credit Selective KV replay caching.
- **Fallback Search**: Queries `/mochy/search?q=<encodedQuery>` when invoked without a `videoId`, with `TrackMatcher` scoring and 30-minute search caching.
- **2-Hour Stream Caching**: Replays and quality switches stay cached in-memory for 2 hours without hitting upstream quota.
- **Auto-Ingest**: Optionally queues missing tracks via `/api/v1/stream/add?id=<videoId>` (`0` credits).
- **Configurable Quality**: Choose `Lossless first` or `AAC first`, toggle FLAC / AAC independently, and control fallback behavior.

## Install in Mochy

1. Open **Mochy → Settings → Modules → Module packs (.mochypck)**.
2. Paste this repository link:
   ```
   https://github.com/ShiroOni30/mochy-muzo-pool
   ```
3. Confirm adding the pack, then open **Muzo Pool (Personal)** settings and paste your **Worker Secret Base URL**:
   ```
   https://universal-lossless-addon.shirooni-audio.workers.dev/k/<your-secret>
   ```
4. Tap **Check server** to verify `/health` connectivity and remaining Worker pool credits.
