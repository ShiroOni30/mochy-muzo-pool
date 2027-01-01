package com.shirooni.muzopool

import com.mochyy.mochymusic.module.AccountState
import com.mochyy.mochymusic.module.CatalogTrack
import com.mochyy.mochymusic.module.DiagnosticStep
import com.mochyy.mochymusic.module.FieldKind
import com.mochyy.mochymusic.module.HttpRequest
import com.mochyy.mochymusic.module.MODULE_API_VERSION
import com.mochyy.mochymusic.module.MatchedTrack
import com.mochyy.mochymusic.module.ModuleFeature
import com.mochyy.mochymusic.module.ModuleField
import com.mochyy.mochymusic.module.ModuleFields
import com.mochyy.mochymusic.module.ModuleHost
import com.mochyy.mochymusic.module.ModuleInfo
import com.mochyy.mochymusic.module.ResolveResult
import com.mochyy.mochymusic.module.SourceModule
import com.mochyy.mochymusic.module.SourceStream
import com.mochyy.mochymusic.module.StreamFormat
import com.mochyy.mochymusic.module.StreamOption
import com.mochyy.mochymusic.module.TrackMatcher
import com.mochyy.mochymusic.module.TrackQuery
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.booleanOrNull
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.intOrNull
import kotlinx.serialization.json.jsonObject
import java.net.URLEncoder
import java.util.Base64
import java.util.Collections
import java.util.concurrent.ConcurrentHashMap

/**
 * Personal Mochy SourceModule backed by our Cloudflare Worker Muzo Pool proxy.
 *
 * - Direct videoId playback calls <baseUrl>/api/v1/stream?id=<videoId>
 *   (8-key Muzo pool rotation, 4-mirror CDN failover, Selective KV 0-credit replays).
 * - Fallback text search calls <baseUrl>/mochy/search?q=<encodedQuery>.
 * - Auto-ingest queues missing tracks via <baseUrl>/api/v1/stream/add?id=<videoId>.
 * - Health verification checks <baseUrl>/health.
 */
class MuzoDataModule : SourceModule, ModuleFields {

    override val info = ModuleInfo(
        id = ID,
        name = "Muzo Pool (Personal)",
        version = "1.0.2",
        description = "True lossless FLAC & AAC streaming via your personal Muzo Pool Worker with 4-mirror failover and zero-credit KV replay",
        apiVersion = MODULE_API_VERSION,
        sourceUrl = "https://github.com/ShiroOni30/mochy-muzo-pool",
        author = "ShiroOni30",
    )

    override val adds: Set<ModuleFeature> = setOf(ModuleFeature.AudioSource)

    override val fields: List<ModuleField> = listOf(
        ModuleField(
            id = FIELD_WORKER_BASE_URL,
            label = "Worker Secret Base URL",
            kind = FieldKind.Text,
            default = "",
            hint = "https://universal-lossless-addon.shirooni-audio.workers.dev/k/<your-secret>",
            description = "Full Cloudflare Worker URL including your /k/<secret> path",
        ),
        ModuleField(
            id = FIELD_QUALITY_ORDER,
            label = "Quality priority",
            kind = FieldKind.Select,
            options = listOf(
                StreamOption(ORDER_LOSSLESS_FIRST, "Lossless first", "Prefer FLAC lossless, fallback to AAC if enabled"),
                StreamOption(ORDER_AAC_FIRST, "AAC first", "Prefer AAC (M4A), fallback to Lossless if enabled"),
            ),
            default = ORDER_LOSSLESS_FIRST,
            description = "Which quality to pick first when both are available",
        ),
        ModuleField(
            id = FIELD_ENABLE_LOSSLESS,
            label = "Enable Lossless (FLAC)",
            kind = FieldKind.Toggle,
            default = "true",
            description = "Allow true lossless FLAC streams",
        ),
        ModuleField(
            id = FIELD_ENABLE_AAC,
            label = "Enable AAC (M4A)",
            kind = FieldKind.Toggle,
            default = "true",
            description = "Allow compressed AAC (M4A) streams",
        ),
        ModuleField(
            id = FIELD_ENABLE_FALLBACK,
            label = "Fallback to other quality",
            kind = FieldKind.Toggle,
            default = "true",
            description = "If the preferred quality is unavailable, play the other enabled quality",
        ),
        ModuleField(
            id = FIELD_AUTO_INGEST,
            label = "Auto-queue missing tracks",
            kind = FieldKind.Toggle,
            default = "true",
            description = "Queue uncached tracks via /api/v1/stream/add (0 credits) for future playback",
        ),
    )

    private lateinit var host: ModuleHost
    private val json = Json { ignoreUnknownKeys = true }

    @Volatile
    private var settings: Map<String, String> = emptyMap()

    @Volatile
    private var quotaBlockedUntilMs: Long = 0L

    private val searchCache = Collections.synchronizedMap(
        object : LinkedHashMap<String, CachedSearch>(128, 0.75f, true) {
            override fun removeEldestEntry(eldest: MutableMap.MutableEntry<String, CachedSearch>?) = size > 250
        }
    )

    private val streamCache = Collections.synchronizedMap(
        object : LinkedHashMap<String, CachedStream>(128, 0.75f, true) {
            override fun removeEldestEntry(eldest: MutableMap.MutableEntry<String, CachedStream>?) = size > 250
        }
    )

    private val missCache = ConcurrentHashMap<String, Long>()
    private val queuedIngestIds = Collections.synchronizedSet(HashSet<String>())

    override fun attach(host: ModuleHost) {
        this.host = host
    }

    override fun onFields(values: Map<String, String>) {
        val prevBase = workerBaseUrl()
        settings = values
        for ((k, v) in values) {
            host.storage.set(k, v)
        }
        val newBase = workerBaseUrl()
        if (newBase != prevBase) {
            searchCache.clear()
            streamCache.clear()
            missCache.clear()
            queuedIngestIds.clear()
            quotaBlockedUntilMs = 0L
            host.storage.set(STORAGE_ACCOUNT_STATUS, null)
        }
    }

    override fun accountState(): AccountState {
        val baseUrl = workerBaseUrl()
        if (!isValidWorkerBaseUrl(baseUrl)) return AccountState.SignedOut
        val cachedStatus = host.storage.get(STORAGE_ACCOUNT_STATUS)
        return if (!cachedStatus.isNullOrBlank()) {
            AccountState.SignedIn(cachedStatus)
        } else {
            AccountState.SignedIn("Worker URL configured")
        }
    }

    override suspend fun verifyAccount(): AccountState {
        val baseUrl = workerBaseUrl()
        if (!isValidWorkerBaseUrl(baseUrl)) return AccountState.SignedOut

        val res = runCatching {
            host.http(
                HttpRequest(
                    url = "$baseUrl/health",
                    headers = workerHeaders(),
                )
            )
        }.getOrNull() ?: return AccountState.Expired("Worker unreachable")

        if (res.code == 401 || res.code == 403) {
            host.storage.set(STORAGE_ACCOUNT_STATUS, null)
            return AccountState.Expired("Invalid Worker secret (${res.code})")
        }
        if (!res.ok) {
            return AccountState.Expired("Worker health error (${res.code})")
        }

        val root = runCatching { json.parseToJsonElement(res.text).jsonObject }.getOrNull()
        val label = if (root != null) {
            val version = root.str("version")?.takeIf { it.isNotBlank() }
            val pool = root["muzoPool"] as? JsonObject
            val remaining = pool?.int("totalRemaining")
            val capacity = pool?.int("totalCapacity")
            when {
                version != null && remaining != null && capacity != null ->
                    "Worker v$version · $remaining/$capacity credits"
                version != null -> "Worker v$version online"
                else -> "Worker online"
            }
        } else {
            "Worker online"
        }

        host.storage.set(STORAGE_ACCOUNT_STATUS, label)
        return AccountState.SignedIn(label)
    }

    override fun signOut() {
        searchCache.clear()
        streamCache.clear()
        missCache.clear()
        queuedIngestIds.clear()
        quotaBlockedUntilMs = 0L
        host.storage.set(STORAGE_ACCOUNT_STATUS, null)
    }

    override suspend fun resolve(track: TrackQuery, picks: Map<String, String>): ResolveResult =
        diagnose(track, picks) {}

    override suspend fun diagnose(
        track: TrackQuery,
        picks: Map<String, String>,
        report: (DiagnosticStep) -> Unit,
    ): ResolveResult {
        val baseUrl = workerBaseUrl()
        if (!isValidWorkerBaseUrl(baseUrl)) {
            report(DiagnosticStep("Worker URL", false, "Set your Worker Secret Base URL in module settings"))
            return ResolveResult.Unavailable("Set your Worker Secret Base URL in module settings")
        }

        val config = currentConfig(picks)
        if (!config.enableLossless && !config.enableAac) {
            report(DiagnosticStep("Quality", false, "Both Lossless and AAC are disabled in settings"))
            return ResolveResult.Unavailable("Both Lossless and AAC are disabled in Muzo Pool settings")
        }

        val now = System.currentTimeMillis()
        if (now < quotaBlockedUntilMs) {
            report(DiagnosticStep("Quota", false, "Worker Muzo pool credits exhausted; waiting before retry"))
            return ResolveResult.Unavailable("Worker Muzo pool credits exhausted")
        }

        val candidates = resolveCandidates(track, baseUrl, report)
            ?: return ResolveResult.Unavailable("Worker search failed")

        if (candidates.isEmpty()) {
            report(DiagnosticStep("Find the song", false, "No matching song found for \"${track.title}\""))
            return ResolveResult.NotFound("No matching song on Muzo Pool")
        }

        val maxAttempts = minOf(candidates.size, 2)
        var lastReason = "No playable stream available"
        var lastWasQuotaOrAuth = false

        for (i in 0 until maxAttempts) {
            val candidate = candidates[i]
            val videoId = candidate.track.id
            report(DiagnosticStep("Stream", null, "Checking streams for $videoId…"))

            val candidateTitle = candidate.track.title.ifBlank { track.title }
            val candidateArtist = candidate.track.artist.ifBlank { track.artists.firstOrNull().orEmpty() }
            when (val streamFetch = fetchStreamPayload(videoId, baseUrl, candidateTitle, candidateArtist)) {
                is StreamFetch.Error -> {
                    lastReason = streamFetch.reason
                    if (streamFetch.fatal) {
                        lastWasQuotaOrAuth = true
                        report(DiagnosticStep("Stream", false, lastReason))
                        return ResolveResult.Unavailable(lastReason)
                    }
                    if (streamFetch.queueIngest && config.autoIngest) {
                        queueIngest(baseUrl, videoId)
                    }
                }
                is StreamFetch.Success -> {
                    val selected = pickQuality(streamFetch.payload, config)
                    if (selected != null) {
                        val resolvedId = streamFetch.payload.id.takeIf { it.isNotBlank() } ?: videoId
                        val matched = MatchedTrack(
                            id = resolvedId,
                            title = candidate.track.title.ifBlank { streamFetch.payload.name ?: track.title },
                            artist = candidate.track.artist.ifBlank { streamFetch.payload.artist ?: track.artists.joinToString(", ") },
                            album = candidate.track.album ?: track.album,
                            durationMs = candidate.track.durationMs ?: track.durationMs,
                            confidence = candidate.score,
                        )
                        report(DiagnosticStep("Stream", true, "${selected.qualityLabel} (${selected.codec})"))
                        return ResolveResult.Found(
                            SourceStream(
                                url = selected.url,
                                format = StreamFormat.Progressive,
                                headers = emptyMap(),
                                sourceLabel = "Muzo Pool",
                                qualityLabel = selected.qualityLabel,
                                matched = matched,
                                codec = selected.codec,
                            )
                        )
                    } else {
                        lastReason = "Requested quality unavailable for $videoId"
                        if (config.autoIngest && !streamFetch.payload.losslessAvailable && !streamFetch.payload.m4aAvailable) {
                            queueIngest(baseUrl, videoId)
                        }
                    }
                }
            }
        }

        if (!lastWasQuotaOrAuth) {
            report(DiagnosticStep("Stream", false, lastReason))
        }
        return ResolveResult.NotFound(lastReason)
    }

    private fun resolveCandidates(
        track: TrackQuery,
        baseUrl: String,
        report: (DiagnosticStep) -> Unit,
    ): List<TrackMatcher.Scored>? {
        val directId = track.videoId?.trim()
        if (directId != null && YT_ID_REGEX.matches(directId)) {
            report(DiagnosticStep("Find the song", true, "Using direct track ID $directId"))
            val directTrack = CatalogTrack(
                id = directId,
                title = track.title,
                artist = track.artists.joinToString(", "),
                album = track.album,
                durationMs = track.durationMs,
                isrc = track.isrc,
            )
            return listOf(TrackMatcher.Scored(directTrack, 1f))
        }

        val cacheKey = buildSearchCacheKey(track)
        val now = System.currentTimeMillis()
        val missedAt = missCache[cacheKey]
        if (missedAt != null && now - missedAt < MISS_TTL_MS) {
            report(DiagnosticStep("Find the song", false, "Cached miss for \"${track.title}\""))
            return emptyList()
        }

        val cached = searchCache[cacheKey]
        if (cached != null && now - cached.cachedAtMs < SEARCH_TTL_MS) {
            report(DiagnosticStep("Find the song", true, "Cached match: ${cached.matches.firstOrNull()?.track?.title ?: "none"}"))
            return cached.matches
        }

        val coreTitle = TrackMatcher.core(track.title).ifBlank { track.title.trim() }
        val firstArtist = track.artists.firstOrNull().orEmpty().trim()
        val query = "$coreTitle $firstArtist".trim()
        if (query.isBlank()) return emptyList()

        report(DiagnosticStep("Find the song", null, "Searching Worker for \"$query\"…"))
        val searchResults = searchWorker(query, baseUrl) ?: return null
        val ranked = TrackMatcher.ranked(track, searchResults)

        if (ranked.isEmpty()) {
            missCache[cacheKey] = now
            return emptyList()
        }

        searchCache[cacheKey] = CachedSearch(ranked, now)
        val top = ranked.first().track
        report(DiagnosticStep("Find the song", true, "${top.title} · ${top.artist}"))
        return ranked
    }

    private fun searchWorker(query: String, baseUrl: String): List<CatalogTrack>? {
        val encoded = URLEncoder.encode(query, "UTF-8")
        val url = "$baseUrl/mochy/search?q=$encoded"

        val res = runCatching {
            host.http(HttpRequest(url = url, headers = workerHeaders()))
        }.getOrNull() ?: return null

        if (res.code == 429) {
            markQuotaBlocked(res.header("retry-after"))
            return null
        }
        if (!res.ok) return null

        return parseMochySearchTracks(res.text)
    }

    internal fun parseMochySearchTracks(body: String): List<CatalogTrack> {
        val root = runCatching { json.parseToJsonElement(body).jsonObject }.getOrNull() ?: return emptyList()
        val items = (root["tracks"] as? JsonArray)
            ?: (root["items"] as? JsonArray)
            ?: (root["results"] as? JsonArray)
            ?: return emptyList()
        val out = ArrayList<CatalogTrack>(items.size)

        for (el in items) {
            val obj = el as? JsonObject ?: continue
            val rawId = obj.str("id")?.trim().orEmpty().ifBlank { obj.str("videoId")?.trim().orEmpty() }
            if (rawId.isBlank()) continue

            val resolvedId = extractVideoIdFromTrackId(rawId)
            val candidateId = resolvedId ?: rawId
            if (!YT_ID_REGEX.matches(candidateId) && !rawId.startsWith("mz_")) continue

            val title = obj.str("title")?.trim().orEmpty()
            if (title.isBlank()) continue

            val artist = obj.str("artist")?.trim()?.takeIf { it.isNotEmpty() }
                ?: obj.stringList("artists").joinToString(", ").takeIf { it.isNotEmpty() }
                ?: obj.stringList("artistNames").joinToString(", ").takeIf { it.isNotEmpty() }
                ?: (obj["artists"] as? JsonArray)
                    ?.mapNotNull { a -> (a as? JsonObject)?.str("name")?.trim()?.takeIf { it.isNotEmpty() } }
                    ?.joinToString(", ")
                    .orEmpty()

            val album = obj.str("album")?.trim()?.takeIf { it.isNotEmpty() }
                ?: (obj["album"] as? JsonObject)?.str("name")?.trim()?.takeIf { it.isNotEmpty() }

            val durationMs = obj.long("durationMs")?.takeIf { it > 0L }
                ?: obj.int("duration")?.takeIf { it > 0 }?.let { it * 1000L }
                ?: obj.int("durationSeconds")?.takeIf { it > 0 }?.let { it * 1000L }
                ?: parseDurationTextMs(obj.str("durationText"))

            val isrc = obj.str("isrc")?.trim()?.takeIf { it.isNotEmpty() }

            out += CatalogTrack(
                id = candidateId,
                title = title,
                artist = artist,
                album = album,
                durationMs = durationMs,
                isrc = isrc,
            )
        }
        return out
    }

    private fun fetchStreamPayload(
        videoId: String,
        baseUrl: String,
        title: String? = null,
        artist: String? = null,
    ): StreamFetch {
        val now = System.currentTimeMillis()
        val cached = streamCache[videoId]
        if (cached != null && now - cached.cachedAtMs < STREAM_TTL_MS && isPayloadFresh(cached.payload)) {
            return StreamFetch.Success(cached.payload)
        }

        val url = if (YT_ID_REGEX.matches(videoId)) {
            val params = StringBuilder("id=").append(URLEncoder.encode(videoId, "UTF-8"))
            val cleanTitle = title?.trim().orEmpty()
            val cleanArtist = artist?.trim().orEmpty()
            if (cleanTitle.isNotEmpty()) {
                params.append("&title=").append(URLEncoder.encode(cleanTitle, "UTF-8"))
            }
            if (cleanArtist.isNotEmpty()) {
                params.append("&artist=").append(URLEncoder.encode(cleanArtist, "UTF-8"))
            }
            "$baseUrl/api/v1/stream?$params"
        } else {
            "$baseUrl/mochy/stream/${URLEncoder.encode(videoId, "UTF-8")}"
        }
        val res = runCatching {
            host.http(HttpRequest(url = url, headers = workerHeaders()))
        }.getOrNull() ?: return StreamFetch.Error("Worker unreachable", fatal = false, queueIngest = false)

        if (res.code == 401 || res.code == 403) {
            return StreamFetch.Error("Invalid Worker secret (${res.code})", fatal = true, queueIngest = false)
        }
        if (res.code == 429) {
            markQuotaBlocked(res.header("retry-after"))
            return StreamFetch.Error("Worker Muzo pool exhausted (429)", fatal = true, queueIngest = false)
        }
        if (res.code == 404) {
            val errMsg = runCatching {
                json.parseToJsonElement(res.text).jsonObject.str("error")
            }.getOrNull()?.takeIf { it.isNotBlank() }
                ?: "Track $videoId not in Muzo catalog yet"
            return StreamFetch.Error(errMsg, fatal = false, queueIngest = YT_ID_REGEX.matches(videoId))
        }
        if (res.code >= 500) {
            return StreamFetch.Error("Worker server error (${res.code})", fatal = false, queueIngest = false)
        }
        if (!res.ok) {
            return StreamFetch.Error("Worker returned ${res.code}", fatal = false, queueIngest = false)
        }

        val payload = parseStreamPayload(res.text)
            ?: return StreamFetch.Error("Invalid stream response from Worker", fatal = false, queueIngest = false)

        streamCache[videoId] = CachedStream(payload, now)
        return StreamFetch.Success(payload)
    }

    internal fun parseStreamPayload(body: String): StreamPayload? {
        val root = runCatching { json.parseToJsonElement(body).jsonObject }.getOrNull() ?: return null
        val avail = root["available"] as? JsonObject
        val codecHint = root.str("codec")?.lowercase()
        val mimeHint = root.str("mimeType")?.lowercase()
        val isAacResponse = codecHint == "aac" || mimeHint?.contains("mp4") == true

        val losslessList = linkedSetOf<String>()
        root.stringList("losslessUrls").forEach { losslessList.add(it) }
        root.str("losslessUrl")?.trim()?.takeIf { it.isNotEmpty() }?.let { losslessList.add(it) }

        val m4aList = linkedSetOf<String>()
        root.stringList("m4aUrls").forEach { m4aList.add(it) }
        root.str("m4aUrl")?.trim()?.takeIf { it.isNotEmpty() }?.let { m4aList.add(it) }

        val fallbackUrls = root.stringList("urls").toMutableList()
        root.str("url")?.trim()?.takeIf { it.isNotEmpty() && it !in fallbackUrls }?.let { fallbackUrls.add(0, it) }

        if (isAacResponse) {
            if (m4aList.isEmpty()) fallbackUrls.forEach { m4aList.add(it) }
        } else {
            fallbackUrls.filterNot { it in m4aList }.forEach { losslessList.add(it) }
        }

        val losslessAvail = avail?.bool("lossless") ?: losslessList.isNotEmpty()
        val m4aAvail = avail?.bool("m4a") ?: m4aList.isNotEmpty()
        val cdnInstances = root.stringList("cdnInstances").ifEmpty {
            (losslessList + m4aList).distinct()
        }

        return StreamPayload(
            id = root.str("id").orEmpty(),
            name = root.str("name") ?: root.str("title"),
            artist = root.str("artist"),
            losslessAvailable = losslessAvail && losslessList.isNotEmpty(),
            m4aAvailable = m4aAvail && m4aList.isNotEmpty(),
            losslessUrls = losslessList.toList(),
            m4aUrls = m4aList.toList(),
            cdnInstances = cdnInstances,
            quality = root.str("quality"),
            codec = root.str("codec"),
            mimeType = root.str("mimeType"),
            bitDepth = root.int("bitDepth"),
            sampleRate = root.int("sampleRate"),
            bitrate = root.int("bitrate"),
        )
    }

    internal fun pickQuality(payload: StreamPayload, config: QualityConfig): SelectedStream? {
        val order = buildQualityOrder(config)
        for (q in order) {
            when (q) {
                QualityKind.LOSSLESS -> {
                    if (payload.losslessAvailable && payload.losslessUrls.isNotEmpty()) {
                        val workingUrl = probePlayableUrl(payload.losslessUrls)
                        if (workingUrl != null) {
                            val depth = payload.bitDepth
                            val rate = payload.sampleRate
                            val label = if (depth != null && depth >= 24 && rate != null && rate > 0) {
                                "Hi-Res FLAC (${depth}-bit/${rate / 1000}kHz)"
                            } else {
                                "Lossless FLAC"
                            }
                            return SelectedStream(url = workingUrl, codec = "FLAC", qualityLabel = label)
                        }
                    }
                }
                QualityKind.AAC -> {
                    if (payload.m4aAvailable && payload.m4aUrls.isNotEmpty()) {
                        val workingUrl = probePlayableUrl(payload.m4aUrls)
                        if (workingUrl != null) {
                            return SelectedStream(url = workingUrl, codec = "AAC", qualityLabel = "AAC M4A")
                        }
                    }
                }
            }
        }
        return null
    }

    private fun probePlayableUrl(urls: List<String>): String? {
        for (url in urls) {
            val res = runCatching {
                host.http(
                    HttpRequest(
                        url = url,
                        headers = mapOf("Range" to "bytes=0-0"),
                    )
                )
            }.getOrNull()
            if (res != null && (res.code == 200 || res.code == 206)) {
                return url
            }
        }
        return null
    }

    internal fun buildQualityOrder(config: QualityConfig): List<QualityKind> {
        val preferred = if (config.qualityOrder == ORDER_AAC_FIRST) QualityKind.AAC else QualityKind.LOSSLESS
        val secondary = if (preferred == QualityKind.AAC) QualityKind.LOSSLESS else QualityKind.AAC

        fun isEnabled(kind: QualityKind): Boolean = when (kind) {
            QualityKind.LOSSLESS -> config.enableLossless
            QualityKind.AAC -> config.enableAac
        }

        val result = ArrayList<QualityKind>(2)
        if (isEnabled(preferred)) {
            result += preferred
            if (config.enableFallback && isEnabled(secondary)) {
                result += secondary
            }
        } else if (isEnabled(secondary)) {
            result += secondary
        }
        return result
    }

    private fun queueIngest(baseUrl: String, videoId: String) {
        if (!YT_ID_REGEX.matches(videoId)) return
        if (!queuedIngestIds.add(videoId)) return
        runCatching {
            host.http(
                HttpRequest(
                    url = "$baseUrl/api/v1/stream/add?id=${URLEncoder.encode(videoId, "UTF-8")}",
                    headers = workerHeaders(),
                )
            )
        }
    }

    private fun markQuotaBlocked(retryAfterHeader: String?) {
        val seconds = retryAfterHeader?.trim()?.toLongOrNull()?.coerceIn(30L, 86_400L) ?: 300L
        quotaBlockedUntilMs = System.currentTimeMillis() + seconds * 1000L
    }

    private fun currentConfig(picks: Map<String, String>): QualityConfig {
        fun read(key: String, default: String): String =
            picks[key]?.takeIf { it.isNotBlank() }
                ?: settings[key]?.takeIf { it.isNotBlank() }
                ?: host.storage.get(key)?.takeIf { it.isNotBlank() }
                ?: default

        return QualityConfig(
            qualityOrder = read(FIELD_QUALITY_ORDER, ORDER_LOSSLESS_FIRST),
            enableLossless = read(FIELD_ENABLE_LOSSLESS, "true").equals("true", ignoreCase = true),
            enableAac = read(FIELD_ENABLE_AAC, "true").equals("true", ignoreCase = true),
            enableFallback = read(FIELD_ENABLE_FALLBACK, "true").equals("true", ignoreCase = true),
            autoIngest = read(FIELD_AUTO_INGEST, "true").equals("true", ignoreCase = true),
        )
    }

    private fun workerBaseUrl(): String =
        normalizeBaseUrl(settings[FIELD_WORKER_BASE_URL] ?: host.storage.get(FIELD_WORKER_BASE_URL))

    private fun isValidWorkerBaseUrl(url: String): Boolean =
        url.isNotBlank() &&
            (url.startsWith("https://") || url.startsWith("http://")) &&
            !url.contains("<your-secret>")

    private fun workerHeaders(): Map<String, String> = mapOf(
        "Accept" to "application/json",
    )

    private fun isPayloadFresh(payload: StreamPayload): Boolean {
        val nowSec = System.currentTimeMillis() / 1000L
        val allUrls = payload.losslessUrls + payload.m4aUrls
        for (rawUrl in allUrls) {
            val expSec = extractQueryExp(rawUrl)
            if (expSec != null && expSec > 1_600_000_000L && expSec <= nowSec + 60L) {
                return false
            }
        }
        return true
    }

    private fun extractQueryExp(rawUrl: String): Long? {
        val qIdx = rawUrl.indexOf('?')
        if (qIdx < 0) return null
        val query = rawUrl.substring(qIdx + 1)
        for (part in query.split('&')) {
            val eq = part.indexOf('=')
            if (eq <= 0) continue
            val key = part.substring(0, eq)
            if (key == "exp" || key == "Expires" || key == "expires" || key == "e") {
                val parsed = part.substring(eq + 1).toLongOrNull()
                if (parsed != null && parsed > 0L) return parsed
            }
        }
        return null
    }

    private fun buildSearchCacheKey(track: TrackQuery): String =
        "${TrackMatcher.core(track.title)}|${track.artists.firstOrNull().orEmpty().lowercase()}|${track.durationMs ?: 0L}"

    private fun parseDurationTextMs(raw: String?): Long? {
        if (raw.isNullOrBlank()) return null
        val parts = raw.trim().split(":").mapNotNull { it.toLongOrNull() }
        return when (parts.size) {
            2 -> (parts[0] * 60 + parts[1]) * 1000L
            3 -> (parts[0] * 3600 + parts[1] * 60 + parts[2]) * 1000L
            else -> null
        }
    }

    private fun JsonObject.str(key: String): String? =
        (this[key] as? JsonPrimitive)?.contentOrNull

    private fun JsonObject.int(key: String): Int? =
        (this[key] as? JsonPrimitive)?.intOrNull

    private fun JsonObject.long(key: String): Long? =
        (this[key] as? JsonPrimitive)?.contentOrNull?.toLongOrNull()

    private fun JsonObject.bool(key: String): Boolean? =
        (this[key] as? JsonPrimitive)?.booleanOrNull

    private fun JsonObject.stringList(key: String): List<String> =
        (this[key] as? JsonArray)?.mapNotNull { (it as? JsonPrimitive)?.contentOrNull?.takeIf { s -> s.isNotBlank() } }.orEmpty()

    internal enum class QualityKind { LOSSLESS, AAC }

    internal data class QualityConfig(
        val qualityOrder: String,
        val enableLossless: Boolean,
        val enableAac: Boolean,
        val enableFallback: Boolean,
        val autoIngest: Boolean,
    )

    internal data class StreamPayload(
        val id: String,
        val name: String?,
        val artist: String?,
        val losslessAvailable: Boolean,
        val m4aAvailable: Boolean,
        val losslessUrls: List<String>,
        val m4aUrls: List<String>,
        val cdnInstances: List<String> = emptyList(),
        val quality: String? = null,
        val codec: String? = null,
        val mimeType: String? = null,
        val bitDepth: Int? = null,
        val sampleRate: Int? = null,
        val bitrate: Int? = null,
    )

    internal data class SelectedStream(
        val url: String,
        val codec: String,
        val qualityLabel: String,
    )

    private sealed interface StreamFetch {
        data class Success(val payload: StreamPayload) : StreamFetch
        data class Error(val reason: String, val fatal: Boolean, val queueIngest: Boolean) : StreamFetch
    }

    private data class CachedSearch(val matches: List<TrackMatcher.Scored>, val cachedAtMs: Long)
    private data class CachedStream(val payload: StreamPayload, val cachedAtMs: Long)

    companion object {
        const val ID = "muzo_pool_personal"

        const val FIELD_WORKER_BASE_URL = "worker_base_url"
        const val FIELD_QUALITY_ORDER = "quality_order"
        const val FIELD_ENABLE_LOSSLESS = "enable_lossless"
        const val FIELD_ENABLE_AAC = "enable_aac"
        const val FIELD_ENABLE_FALLBACK = "enable_fallback"
        const val FIELD_AUTO_INGEST = "auto_ingest"

        const val ORDER_LOSSLESS_FIRST = "lossless_first"
        const val ORDER_AAC_FIRST = "aac_first"

        private const val STORAGE_ACCOUNT_STATUS = "muzo_pool_status"
        private const val SEARCH_TTL_MS = 30 * 60 * 1000L
        private const val STREAM_TTL_MS = 2 * 60 * 60 * 1000L
        private const val MISS_TTL_MS = 10 * 60 * 1000L

        private val YT_ID_REGEX = Regex("^[A-Za-z0-9_-]{11}$")

        internal fun normalizeBaseUrl(raw: String?): String =
            raw.orEmpty().trim().replace(Regex("/+$"), "")

        internal fun extractVideoIdFromTrackId(rawId: String): String? {
            val clean = rawId.trim()
            if (YT_ID_REGEX.matches(clean)) return clean
            if (clean.startsWith("mz_")) {
                val b64 = clean.removePrefix("mz_")
                val decoded = runCatching {
                    String(Base64.getUrlDecoder().decode(b64), Charsets.UTF_8).trim()
                }.getOrNull()
                if (decoded != null && YT_ID_REGEX.matches(decoded)) return decoded
            }
            return null
        }
    }
}
