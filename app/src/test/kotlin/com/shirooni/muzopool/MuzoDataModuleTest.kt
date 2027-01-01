package com.shirooni.muzopool

import com.mochyy.mochymusic.module.AccountState
import com.mochyy.mochymusic.module.HttpRequest
import com.mochyy.mochymusic.module.HttpResponse
import com.mochyy.mochymusic.module.ModuleHost
import com.mochyy.mochymusic.module.ModuleStorage
import com.mochyy.mochymusic.module.ResolveResult
import com.mochyy.mochymusic.module.TrackQuery
import kotlinx.coroutines.test.runTest
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.File

class MuzoDataModuleTest {

    private class FakeStorage : ModuleStorage {
        private val data = HashMap<String, String>()
        override fun get(key: String): String? = data[key]
        override fun set(key: String, value: String?) {
            if (value == null) data.remove(key) else data[key] = value
        }
    }

    private class FakeHost(
        private val responder: (HttpRequest) -> HttpResponse,
    ) : ModuleHost {
        override val storage: ModuleStorage = FakeStorage()
        override val folder: File = File(System.getProperty("java.io.tmpdir"), "muzo-pool-test")
        val requests = ArrayList<HttpRequest>()

        override fun http(request: HttpRequest): HttpResponse {
            requests += request
            return responder(request)
        }

        override fun log(message: String) {}
    }

    private val testBaseUrl = "https://universal-lossless-addon.shirooni-audio.workers.dev/k/test-secret"

    private val fullStreamJson = """
        {
          "id": "R-hYM3BqTbA",
          "name": "Self Aware",
          "title": "Self Aware",
          "artist": "Temper City",
          "available": { "m4a": true, "lossless": true },
          "losslessUrl": "https://calm-bread-1e03.muzom4andlossless.workers.dev/muzo/cnd/flac/lossless/R-hYM3BqTbA?exp=1&sig=a",
          "losslessUrls": [
            "https://calm-bread-1e03.muzom4andlossless.workers.dev/muzo/cnd/flac/lossless/R-hYM3BqTbA?exp=1&sig=a",
            "https://odd-frog-5512.antig9469.workers.dev/muzo/cnd/flac/lossless/R-hYM3BqTbA?exp=1&sig=a"
          ],
          "m4aUrl": "https://velamhere-img.hf.space/muzo/cnd/m4a/stream/R-hYM3BqTbA?exp=1&sig=b",
          "m4aUrls": [
            "https://velamhere-img.hf.space/muzo/cnd/m4a/stream/R-hYM3BqTbA?exp=1&sig=b"
          ],
          "url": "https://calm-bread-1e03.muzom4andlossless.workers.dev/muzo/cnd/flac/lossless/R-hYM3BqTbA?exp=1&sig=a",
          "urls": [
            "https://calm-bread-1e03.muzom4andlossless.workers.dev/muzo/cnd/flac/lossless/R-hYM3BqTbA?exp=1&sig=a",
            "https://odd-frog-5512.antig9469.workers.dev/muzo/cnd/flac/lossless/R-hYM3BqTbA?exp=1&sig=a"
          ],
          "cdnInstances": [
            "https://calm-bread-1e03.muzom4andlossless.workers.dev/muzo/cnd/flac/lossless/R-hYM3BqTbA?exp=1&sig=a",
            "https://odd-frog-5512.antig9469.workers.dev/muzo/cnd/flac/lossless/R-hYM3BqTbA?exp=1&sig=a",
            "https://velamhere-img.hf.space/muzo/cnd/m4a/stream/R-hYM3BqTbA?exp=1&sig=b"
          ],
          "quality": "HI_RES_LOSSLESS",
          "codec": "flac",
          "mimeType": "audio/flac",
          "bitDepth": 24,
          "sampleRate": 96000,
          "bitrate": 2800000
        }
    """.trimIndent()

    private val aacOnlyStreamJson = """
        {
          "id": "R-hYM3BqTbA",
          "name": "Self Aware",
          "artist": "Temper City",
          "available": { "m4a": true, "lossless": false },
          "losslessUrl": null,
          "losslessUrls": [],
          "m4aUrl": "https://velamhere-img.hf.space/muzo/cnd/m4a/stream/R-hYM3BqTbA?exp=1&sig=b",
          "m4aUrls": [
            "https://velamhere-img.hf.space/muzo/cnd/m4a/stream/R-hYM3BqTbA?exp=1&sig=b"
          ],
          "url": "https://velamhere-img.hf.space/muzo/cnd/m4a/stream/R-hYM3BqTbA?exp=1&sig=b",
          "urls": [
            "https://velamhere-img.hf.space/muzo/cnd/m4a/stream/R-hYM3BqTbA?exp=1&sig=b"
          ],
          "codec": "aac",
          "mimeType": "audio/mp4"
        }
    """.trimIndent()

    @Test
    fun `normalizes worker base url and trims whitespace and slashes`() {
        assertEquals(
            testBaseUrl,
            MuzoDataModule.normalizeBaseUrl("  $testBaseUrl///   "),
        )
        assertEquals(
            "R-hYM3BqTbA",
            MuzoDataModule.extractVideoIdFromTrackId("mz_Ui1oWU0zQnFUYkE"),
        )
        assertNull(MuzoDataModule.extractVideoIdFromTrackId("mz_not-valid"))
    }

    @Test
    fun `missing worker url returns unavailable with zero http calls`() = runTest {
        val host = FakeHost { error("Should not make HTTP calls") }
        val module = MuzoDataModule().apply {
            attach(host)
            onFields(emptyMap())
        }
        val res = module.resolve(TrackQuery("Eastside", listOf("benny blanco"), videoId = "74qn0eJSjpA"), emptyMap())
        assertTrue(res is ResolveResult.Unavailable)
        assertEquals(0, host.requests.size)
    }

    @Test
    fun `both qualities disabled returns unavailable with zero http calls`() = runTest {
        val host = FakeHost { error("Should not make HTTP calls") }
        val module = MuzoDataModule().apply {
            attach(host)
            onFields(mapOf(
                MuzoDataModule.FIELD_WORKER_BASE_URL to testBaseUrl,
                MuzoDataModule.FIELD_ENABLE_LOSSLESS to "false",
                MuzoDataModule.FIELD_ENABLE_AAC to "false",
            ))
        }
        val res = module.resolve(TrackQuery("Eastside", listOf("benny blanco"), videoId = "74qn0eJSjpA"), emptyMap())
        assertTrue(res is ResolveResult.Unavailable)
        assertEquals(0, host.requests.size)
    }

    @Test
    fun `direct videoId hits worker v1 stream without api key headers and fails over across mirrors`() = runTest {
        var streamApiCalls = 0
        val host = FakeHost { req ->
            assertFalse(req.headers.containsKey("X-API-Key"))
            assertFalse(req.headers.containsKey("Authorization"))
            when {
                req.url.startsWith("$testBaseUrl/api/v1/stream?id=R-hYM3BqTbA") -> {
                    streamApiCalls++
                    HttpResponse(200, fullStreamJson.toByteArray())
                }
                req.url.startsWith("https://calm-bread-1e03") -> HttpResponse(502, ByteArray(0))
                req.url.startsWith("https://odd-frog-5512") -> HttpResponse(206, ByteArray(1))
                req.url.startsWith("https://velamhere-img.hf.space") -> HttpResponse(206, ByteArray(1))
                else -> HttpResponse(404, ByteArray(0))
            }
        }
        val module = MuzoDataModule().apply {
            attach(host)
            onFields(mapOf(
                MuzoDataModule.FIELD_WORKER_BASE_URL to "$testBaseUrl///",
                MuzoDataModule.FIELD_QUALITY_ORDER to MuzoDataModule.ORDER_LOSSLESS_FIRST,
            ))
        }

        val track = TrackQuery("Self Aware", listOf("Temper City"), videoId = "R-hYM3BqTbA")
        val first = module.resolve(track, emptyMap()) as ResolveResult.Found
        assertEquals("FLAC", first.stream.codec)
        assertEquals("Hi-Res FLAC (24-bit/96kHz)", first.stream.qualityLabel)
        assertTrue(first.stream.url.startsWith("https://odd-frog-5512"))
        assertTrue(first.stream.headers.isEmpty())
        assertEquals(1, streamApiCalls)

        // Switch quality to AAC first -> served from 2h stream cache with 0 extra Worker calls
        module.onFields(mapOf(
            MuzoDataModule.FIELD_WORKER_BASE_URL to testBaseUrl,
            MuzoDataModule.FIELD_QUALITY_ORDER to MuzoDataModule.ORDER_AAC_FIRST,
        ))
        val second = module.resolve(track, emptyMap()) as ResolveResult.Found
        assertEquals("AAC", second.stream.codec)
        assertTrue(second.stream.url.startsWith("https://velamhere-img.hf.space"))
        assertEquals(1, streamApiCalls)
    }

    @Test
    fun `fallback setting controls whether unavailable lossless falls back to aac`() = runTest {
        val host = FakeHost { req ->
            if (req.url.contains("/muzo/cnd/")) HttpResponse(206, ByteArray(1))
            else HttpResponse(200, aacOnlyStreamJson.toByteArray())
        }
        val module = MuzoDataModule().apply {
            attach(host)
            onFields(mapOf(
                MuzoDataModule.FIELD_WORKER_BASE_URL to testBaseUrl,
                MuzoDataModule.FIELD_QUALITY_ORDER to MuzoDataModule.ORDER_LOSSLESS_FIRST,
                MuzoDataModule.FIELD_ENABLE_LOSSLESS to "true",
                MuzoDataModule.FIELD_ENABLE_AAC to "true",
                MuzoDataModule.FIELD_ENABLE_FALLBACK to "true",
            ))
        }

        val track = TrackQuery("Self Aware", listOf("Temper City"), videoId = "R-hYM3BqTbA")
        val withFallback = module.resolve(track, emptyMap())
        assertTrue(withFallback is ResolveResult.Found)
        assertEquals("AAC", (withFallback as ResolveResult.Found).stream.codec)

        module.onFields(mapOf(
            MuzoDataModule.FIELD_WORKER_BASE_URL to testBaseUrl,
            MuzoDataModule.FIELD_QUALITY_ORDER to MuzoDataModule.ORDER_LOSSLESS_FIRST,
            MuzoDataModule.FIELD_ENABLE_LOSSLESS to "true",
            MuzoDataModule.FIELD_ENABLE_AAC to "true",
            MuzoDataModule.FIELD_ENABLE_FALLBACK to "false",
        ))
        val withoutFallback = module.resolve(track, emptyMap())
        assertTrue(withoutFallback is ResolveResult.NotFound)
    }

    @Test
    fun `mochy search parses tracks array and decodes mz_ ids to direct videoId stream calls`() = runTest {
        val mochySearchJson = """
            {
              "tracks": [
                {
                  "id": "mz_Ni1aMUgyTUlSeUE",
                  "title": "Eastside (LOFI)",
                  "artist": "Swattrex",
                  "artists": ["Swattrex"],
                  "duration": 172,
                  "durationMs": 172000
                },
                {
                  "id": "mz_NzRxbjBlSlNqcEE",
                  "title": "Eastside",
                  "artist": "benny blanco, Halsey, Khalid",
                  "artists": ["benny blanco", "Halsey", "Khalid"],
                  "album": "Eastside",
                  "duration": 174,
                  "durationMs": 174000
                }
              ]
            }
        """.trimIndent()

        var streamUrlSeen = ""
        val host = FakeHost { req ->
            when {
                req.url.startsWith("$testBaseUrl/mochy/search?q=") -> HttpResponse(200, mochySearchJson.toByteArray())
                req.url.startsWith("$testBaseUrl/api/v1/stream?id=74qn0eJSjpA") -> {
                    streamUrlSeen = req.url
                    HttpResponse(200, fullStreamJson.replace("R-hYM3BqTbA", "74qn0eJSjpA").toByteArray())
                }
                req.url.contains("/muzo/cnd/") -> HttpResponse(206, ByteArray(1))
                else -> HttpResponse(404, ByteArray(0))
            }
        }
        val module = MuzoDataModule().apply {
            attach(host)
            onFields(mapOf(MuzoDataModule.FIELD_WORKER_BASE_URL to testBaseUrl))
        }

        val res = module.resolve(
            TrackQuery("Eastside", listOf("benny blanco", "Halsey", "Khalid"), durationMs = 173_000L),
            emptyMap(),
        )
        assertTrue(res is ResolveResult.Found)
        assertEquals("74qn0eJSjpA", (res as ResolveResult.Found).stream.matched.id)
        assertTrue(streamUrlSeen.startsWith("$testBaseUrl/api/v1/stream?id=74qn0eJSjpA"))
        assertTrue(streamUrlSeen.contains("&title=Eastside"))
    }

    @Test
    fun `missing track triggers worker auto-ingest add endpoint`() = runTest {
        val addUrls = ArrayList<String>()
        val host = FakeHost { req ->
            if (req.url.startsWith("$testBaseUrl/api/v1/stream/add?id=")) {
                addUrls += req.url
                HttpResponse(200, """{"queued":["74qn0eJSjpA"]}""".toByteArray())
            } else {
                HttpResponse(404, """{"error":"Track 74qn0eJSjpA not in Muzo catalog yet"}""".toByteArray())
            }
        }
        val module = MuzoDataModule().apply {
            attach(host)
            onFields(mapOf(
                MuzoDataModule.FIELD_WORKER_BASE_URL to testBaseUrl,
                MuzoDataModule.FIELD_AUTO_INGEST to "true",
            ))
        }

        val res = module.resolve(TrackQuery("Eastside", listOf("benny blanco"), videoId = "74qn0eJSjpA"), emptyMap())
        assertTrue(res is ResolveResult.NotFound)
        assertEquals(listOf("$testBaseUrl/api/v1/stream/add?id=74qn0eJSjpA"), addUrls)
    }

    @Test
    fun `verifyAccount checks worker health endpoint without raw api keys`() = runTest {
        val healthJson = """{"ok":true,"version":"10.1.0","muzoPool":{"totalRemaining":1564,"totalCapacity":1600}}"""
        var requestedUrl = ""
        val host = FakeHost { req ->
            requestedUrl = req.url
            assertFalse(req.headers.containsKey("X-API-Key"))
            HttpResponse(200, healthJson.toByteArray())
        }
        val module = MuzoDataModule().apply {
            attach(host)
            onFields(mapOf(MuzoDataModule.FIELD_WORKER_BASE_URL to " $testBaseUrl/ "))
        }

        val state = module.verifyAccount()
        assertEquals("$testBaseUrl/health", requestedUrl)
        assertEquals(AccountState.SignedIn("Worker v10.1.0 · 1564/1600 credits"), state)
    }
}
