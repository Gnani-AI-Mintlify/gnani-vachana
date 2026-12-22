# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.13.1] - 2026-12-22

### Fixed

- **Batch `format` on Prisma v2.5.** `GnaniSTTBatchClient` refused `format` for every model except `prisma-v3.0`. The batch controller takes `"verbatim"` and `"transcribe"` (ITN) on any model; only `"codemix"` needs v3.0. The error for `"codemix"` on v2.5 now says so.
- **TTS `AudioConfig(encoding="pcm_s16le")`.** The service documents `pcm_s16le` (signed 16-bit little-endian PCM) as an encoding, but the SDK refused it locally. It is accepted now.
- **Several languages on Prisma v2.5 REST.** `GnaniSTTClient.transcribe()` rejected a comma-separated `language_code`. `language_code="hi-IN,en-IN"` (two or more distinct supported codes) is now sent as `language_code` and `multi_lang_codes`, which is what the service expects for this model. Prisma v3.0 still uses `language_code="indic-auto"` with `language_candidates`.

## [0.13.0] - 2026-12-22

### Changed

- **Batch `keywords`, `topic` and `speaker_names` now work in any combination, and `topic` has no 30-character minimum** (up to 1,600 characters, as on REST). The SDK used to refuse `keywords` + `speaker_names`, `topic` + `speaker_names` and topics under 30 characters; the batch controller accepts all of them (checked against its code and the production API). `previous_text` is still not available on batch: the controller refuses it.

### Added

- **Find-and-replace: `substitutions`** on `GnaniSTTClient.transcribe()` / `transcribe_bytes()`, `GnaniSTTStreamClient` and `GnaniSTTBatchClient.create_job()` / `transcribe()` (and the async batch client). 1-10 rules of `{"patterns": ["h d f c", "hdfc"], "replacement": "HDFC"}`, matched as whole words, case-insensitively. Sent as `enable_substitution` + `substitution_map` (REST form field, batch config) or `x-enable-substitution` + `x-substitution-map` (realtime headers). Checked locally: rule count, pattern length, empty or duplicate patterns, and one pattern in two rules with different replacements. Any model.
- **Word boosting on REST and realtime: `bias_words` and `bias_score`**, the same names and limits as batch (up to 100 words; score 0, 0.5, 1, 1.5 or 2; a score needs words). Sent as `bias_list` / `bias_score` (REST) or `x-bias-list` / `x-bias-score` (realtime). With `prisma-v3.0` the server uses `bias_words` as `keywords`.
- **Request context on the realtime client: `topic`, `previous_text` and `speaker_names`**, `prisma-v3.0` only, validated like REST. Sent as the `topic`, `previous_text` and `speaker_names` handshake headers (name lists JSON-escaped so they stay ASCII).

## [0.12.0] - 2026-12-02

### Fixed

- **TTS docstrings now match the code.** The `synthesize()`, `synthesize_stream()` and the other TTS client docstrings said the default model was `timbre-v2.0` and that `language` worked on `timbre-v2.5` only. The default model is `timbre-v2.5` (it has been since `timbre-v2.0` was retired), and `language` is accepted for both `timbre-v2.5` and `timbre-v3.0`. They also now say that the default voice `Pranav` is a `timbre-v2.5` voice, so `model="timbre-v3.0"` needs a `timbre-v3.0` voice or raises `ValueError`, and that a `language` left out is not sent and the service decides. Documentation only: no behaviour changes.

## [0.11.0] - 2026-11-17

### Added

- **LLM clients (`gnani.llm`) for the chat completions API (VAC-418)** (`POST /v1/chat/completions`, default model `evon-v3.5`): `GnaniLLMClient` and `AsyncGnaniLLMClient`, thin subclasses of the official `openai.OpenAI` and `openai.AsyncOpenAI`. Use `client.chat.completions.create(...)`; typed responses, streaming (`stream=True`), tools, retries (`max_retries`, default 2), timeouts and the `openai` error classes come from the `openai` package.
  - **New optional extra:** `pip install "gnani-vachana[llm]"` (needs `openai>=1.40`). STT and TTS need nothing extra, and `import gnani` works without it; `gnani.llm` is imported on first use and says how to install the extra if `openai` is missing.
  - **`stream=False` is the default.** The API streams unless told not to (the reverse of OpenAI), and the `openai` package leaves `stream` out when it is not set, so a plain `create()` would return raw server-sent events. The clients send `stream=False` unless you pass `stream=True`.
  - **The gateway's error shape is kept.** A rejected key comes back as `{"detail": {"error_code", "message"}}`, which `openai` reduces to "Error code: 401". The message is restored and `error_code` is put in `e.code`.
  - **The key is sent as `X-API-Key-ID` as well as `Authorization: Bearer`.** The production gateway reads only `X-API-Key-ID` and answers `401 MISSING_API_KEY` to a bare Bearer token, which is all `openai` sends. A `default_headers` you pass wins.
  - `api_key` falls back to `GNANI_API_KEY` (never `OPENAI_API_KEY`); `base_url` defaults to `https://api.vachana.ai` and `/v1` is added when missing; `timeout` defaults to 120 s.
  - The model server's extra fields (`prompt_logprobs`, `kv_transfer_params`, `stop_reason`, ...) are not removed. They stay in `model_extra` / `model_dump()`.

## [0.10.0] - 2026-11-16

### Added

- **21 new `timbre-v3.0` voices (VAC-584, VAC-585).** `TIMBRE_V30_VOICES` and `GnaniTTSClient.supported_voices(model="timbre-v3.0")` now list 34 voices (13 before): `Anitasingh`, `Lakshmidevi`, `Priyasharm`, `Rahulmehta`, `Vikramdasu`, `Sohini`, `Arko`, `Sunaina`, `Rajeev`, `Rajni`, `Mahendra`, `Neelam`, `Rakesh`, `Shruthi`, `Manjunath`, `Rekha`, `Vinod`, `Santosh`, `Sneha`, `Nitin` and `Swathi`. Every voice speaks all ten languages. Names are case-sensitive. **Needs the service change `vachana-tts` !144 to be deployed**: before it, the service rejects the new voices. The SDK still holds no per-voice speed table.

- **VAD tuning for the Realtime STT stream (VAC-561).** `GnaniSTTStreamClient` takes six new options, sent as connection headers: `vad_threshold` (`x-vad-threshold`, 0.0-1.0), `min_silence_ms` (`x-min-silence-ms`, 100-2000), `min_speech_ms` (`x-min-speech-ms`, 50-2000), `min_segment_ms` (`x-min-segment-ms`, 100-1000), `max_speech_s` (`x-max-speech-s`, 5.0-120.0) and `idle_timeout_sec` (`x-idle-timeout-sec`, 5-900). Omitted options send nothing and keep the server default. Out-of-range or wrongly typed values (a `bool` is never accepted) raise `ValueError` from the constructor. Names, types and ranges match the LiveKit plugin. The ranges are exported as `gnani.stt.STREAM_TUNING_OPTIONS` (with `StreamTuningOption`) and a single value is checked by `gnani.stt.validate_stream_tuning()`, so downstream plugins can reuse them.

- **Timbre 3.0 speed handling (VAC-559, VAC-557, VAC-554).** `timbre-v3.0` accepts `speed` from `0.8` to `1.2` (it only produces `0.8`, `1.0` and `1.2`; the service rounds to the nearest). `timbre-v2.5` stays at `0.85` to `1.15`. The new `gnani.tts.SPEED_RANGES` holds the range per model, and a speed outside it raises `ValueError` before anything is sent, naming the model and its range. A `bool` or non-number speed raises `ValueError` too. The speed is sent as given: the SDK does not round it. **Needs the service change of VAC-554 to be deployed**: before it, the service rejects `timbre-v3.0` speeds below `0.85` and above `1.15`.
  - **`timbre-v3.0` without `speed` now sends no `speed`**, so the service applies the voice's own speed. Before, the SDK always sent `1.0`, so no voice default could apply. `timbre-v2.5` still sends `1.0`. The SDK holds no per-voice speed table.
  - `MIN_SPEED` and `MAX_SPEED` keep their values (`0.85` and `1.15`) and are now the `timbre-v2.5` range; they are no longer the check for `timbre-v3.0`.

### Changed

- The README now describes the models the client accepts: `timbre-v2.5` (default) and `timbre-v3.0`. `timbre-v2.0` was dropped from the code earlier but the docs still showed it as the default.

## [0.9.0] - 2026-10-27

### Added

- **`prisma-v3.0` STT model** — opt-in with `model="prisma-v3.0"` on `GnaniSTTClient.transcribe()` / `transcribe_bytes()`, `GnaniSTTStreamClient` and `GnaniSTTBatchClient.create_job()` / `transcribe()` (and the async batch client). Requests without `model` are unchanged.
  - `language_code="indic-auto"` lets the model identify the language (batch also takes it as a spelling of `"auto"`).
  - `language_candidates` (REST, streaming): 2-4 likely languages with `"indic-auto"`. Sent as `multi_lang_codes` / `x-language-candidates`. Batch takes 2-4 codes in `language_code`; more than 4 is refused for this model.
  - `format="codemix"` (REST, streaming, batch) and `format="transliterate"` (REST, streaming; romanised output).
  - Context: `keywords` (REST, streaming, batch), `topic` and `speaker_names` (REST, batch), `previous_text` (REST). REST and streaming take any combination and any non-empty `topic` / `previous_text` (as `asr-server` does); batch keeps the controller's rules (`keywords`, `topic`, `topic` + `keywords`, or `speaker_names`; topic 30-1,600 characters).
  - These options raise `ValueError` with any other model, before anything is uploaded.
  - `StreamTranscriptEvent.detected_language_code`, `BatchSegment.language` (per segment) and `BatchFile.language` (per file). REST responses carry `detected_language_code` and `truncated` in the returned dict.
  - Exports `PRISMA_V3_MODEL`, `PRISMA_V3_FORMATS` and `INDIC_AUTO_LANGUAGE_CODE`.
- `enable_itn` on `GnaniSTTStreamClient` (sent as `x-enable-itn`) turns ITN on without choosing a format, e.g. for Tamil.
- `model` is now a parameter of the REST and streaming clients (passed through as the `model` form field / `x-model` header).

### Fixed

- **Streaming `itn_native_numerals`** — the option was sent as an `itn_native_numerals` header, which the server does not read, so it had no effect. It is now sent as `x-itn-native-numerals` only.
- **Streaming `format="verbatim"`** — `GnaniSTTStreamClient` never sent `x-format: verbatim`, and the server turns ITN on for `hi-IN` / `en-IN` when `x-format` is missing, so Hindi and English streams could not switch ITN off. `format` now defaults to `None` (no header, server default — the same wire behaviour as before for callers who did not pass it), and an explicit `"verbatim"` or `"transcribe"` is always sent.
- **`StreamError.message`** — the published docs read `e.message` on a `StreamError`, which did not exist, so that `except` branch itself raised `AttributeError`. The message is now available as `.message` too (`str(e)` is unchanged).
- **`APIError.error_code` for batch errors** — the batch controller reports `{"error": "JOB_NOT_FOUND", "message": ...}`, which `error_code` did not read, so it returned `None` for every controller error. It now reads `error` too.

### Unchanged

- Batch local uploads stay limited to 10 MB per file (ZIP: 50 MB). Larger files (presigned upload via `/stt/v3/batch/v2/jobs`) are planned for a later release; use public URLs for larger audio meanwhile.

## [0.8.1] - 2026-10-06

### Fixed

- **Batch client rate limits** — requests refused with `429 RATE_LIMITED` (seen on the first status poll right after create + start) are now retried up to 5 times, honouring `Retry-After`, else 1/2/4/8/16 s. Reads are also retried on 502/503/504. Uploads are rewound before each retry.

## [0.8.0] - 2026-10-06

### Added

- **Batch STT** — `GnaniSTTBatchClient` for `/stt/v3/batch/jobs`. `client.transcribe(files, language_code)` creates, starts and waits for a job in one call and returns the transcripts; `create_job()` / `get_job()` / `list_jobs()` and `BatchJob.wait()` / `.files()` / `.save()` / `.cancel()` give step-by-step control. Accepts paths, directories, globs, ZIPs, bytes, file objects, or public URLs; validates limits before uploading; sends only the file basename (a `../` in the multipart filename is blocked by Cloudflare's WAF). Exports `BatchJob`, `BatchFile`, `BatchSegment`, `BatchResult`.
- `BatchTimeoutError`, `BatchJobFailedError`, and `APIError.error_code` (e.g. `TOO_MANY_FILES`).
- **`AsyncGnaniSTTBatchClient`** — the same API for `asyncio` (`await client.transcribe(...)`, `async for job in client.list_jobs()`). Runs on worker threads over `requests`, so no new dependency; transcripts are downloaded concurrently. Exports `AsyncBatchJob`, `AsyncBatchFile`, `AsyncBatchResult`.
- Not yet supported: files over 10 MB (resumable upload).

## [0.7.9] - 2026-07-20

## [0.7.8] - 2026-07-17

### Added

- **TTS `speed` parameter** — optional speaking-rate control for `timbre-v2.5` on all TTS clients (REST, SSE, WebSocket). Range `0.85`–`1.15`, default `1.0`. Exported as `DEFAULT_SPEED`, `MIN_SPEED`, and `MAX_SPEED` from `gnani.tts`.

## [0.7.7] - 2026-07-15

### Added

- **Timbre TTS models** — `timbre-v2.0` (default) and `timbre-v2.5` are the supported model IDs.
- **`timbre-v2.5` voice catalog** — 42 Timbre voices across Hindi, English, Tamil, Telugu, Kannada, Malayalam, Marathi, Bengali, Gujarati, Punjabi, and Hinglish (`TIMBRE_V25_VOICES`).
- **Timbre v2.5 request controls** — optional `language` parameter on all TTS clients (REST, SSE, WebSocket), **only when `model="timbre-v2.5"`**.
- **Timbre test suite** — `test_tts_timbre_v25_*` pytest files and `test_tts_timbre_v25.py` standalone script mirroring the existing REST/SSE/WebSocket test layout.

### Changed

- **BREAKING:** `vachana-voice-v3` has been **renamed to `timbre-v2.0`**. The old name is no longer accepted — update `model="vachana-voice-v3"` to `model="timbre-v2.0"` or omit `model` to use the default.
- `GnaniTTSClient.supported_voices()` accepts an optional `model` argument to return the voice catalog for `timbre-v2.0` or `timbre-v2.5`.
- Voice validation is now model-aware; legacy voices (`Shubhra`, etc.) are valid only for `timbre-v2.0`.
- **README** and **DEVELOPMENT.md** document Timbre models, voice catalogs, optional controls, and the new test layout.

### Removed

- **`vachana-voice-v3` model ID** — replaced by `timbre-v2.0`.
- **`MODEL_ALIASES`** — no longer exported; there is no client-side alias for the old name.

## [0.7.6] - 2026-07-15

## [0.7.5] - 2026-07-14

### Removed

- **Code-switching and auto-detect language modes** — REST and WebSocket STT now accept only single BCP-47 language codes (e.g. `"hi-IN"`). Removed comma-separated `language_code` values, `GnaniSTTStreamClient.AUTO_DETECT`, and the `preferred_language` parameter.
## [0.7.4] - 2026-07-14

## [0.7.3] - 2026-07-14

### Changed

- **Local development uses [uv](https://docs.astral.sh/uv/)** — `scripts/setup.sh` creates `.venv` with `uv venv` and installs via `uv sync --extra dev`. `Makefile`, `release.sh`, and CI workflows use `uv run`. `uv.lock` is generated locally for reproducible installs.

## [0.7.2] - 2026-07-14

### Fixed

- **WebSocket compatibility with `websockets` 12.x** — the STT and TTS realtime clients passed `additional_headers` to `websockets.connect()`, which only exists in `websockets >= 13`. On `websockets` 12.x (still allowed by the `>=12.0` requirement, and commonly pinned by other libraries such as `gradio-client`, which requires `<13`) the connection failed with `TypeError: create_connection() got an unexpected keyword argument 'additional_headers'`. The clients now select `additional_headers` (>= 13) or `extra_headers` (< 13) based on the installed version, so all realtime STT/TTS flows work across `websockets` 12–15.

### Added

- **STT streaming sample rates** — `GnaniSTTStreamClient` now accepts `44100` and `48000` Hz in addition to `8000` and `16000`, matching the documented `x-sample-rate` values. See [STT Realtime — Connection Headers](https://docs.gnani.ai/api/STT/stt-websocket). New constants `SAMPLE_RATE_44K`, `SAMPLE_RATE_48K`, and `STREAM_SUPPORTED_SAMPLE_RATES` are exported from `gnani.stt`.
- **STT REST language auto-detection** — `transcribe()` and `transcribe_bytes()` now accept any comma-separated combination of supported single language codes (e.g. `"en-IN,ta-IN"`) to enable server-side auto-detection, per the [REST STT docs](https://docs.gnani.ai/api/STT/speech-to-text).
- **CI workflow** — GitHub Actions `CI` workflow runs ruff, mypy, and the test suite across Python 3.9–3.13 on every push and pull request.
- **Test suite is now committed** — `tests/`, `Makefile`, and `scripts/` are no longer gitignored, so the full unit + live integration suite can be run in CI and verified independently (`git clone` → `pip install -e ".[dev]"` → `pytest tests/`). An sdist `include = ["/gnani"]` filter was added so the published wheel/sdist still ship only `gnani/`; `playground/` and generated `tests/output/` artifacts stay gitignored.

### Changed

- **STT REST response** — documented that the API response no longer includes a `timestamp` field. It now returns `success`, `request_id`, and `transcript` plus metadata (`model`, `processing_time`, `end_to_end_latency`). Docstrings updated accordingly.
- **PyPI publish** — the publish workflow now triggers on `v*.*.*` tag pushes (in addition to GitHub Releases), validates that the tag matches the `pyproject.toml` version, and runs `twine check` on the built distribution before uploading.

### Notes

- **TTS `oggopus` encoding** requires `container="raw"` (the API rejects `oggopus` with `container="ogg"`). The `ogg` container is not accepted for any encoding. Use `container="raw"` for Opus output and `container="wav"`/`"mp3"` for PCM output.

## [0.7.1] - 2026-07-02

### Changed

- **TTS voices** — updated to 4 official voices: Pranav, Kaveri, Shubhra, Deepak. Removed legacy voices (Karan, Simran, Nara, Riya, Viraj, Raju). Default voice changed from `"Karan"` to `"Pranav"`. See [Available Voices](https://docs.gnani.ai/api/TTS/tts-sse#available-voices).

## [0.7.0] - 2026-07-01

### Added

- Comprehensive QA test suite, `Makefile`, versioning scripts.
- Docstring updates (Google-style), ruff ignore rules for pre-existing patterns.

## [0.6.0] - 2026-06-24

### Changed

- **Package renamed** — PyPI distribution name changed from `gnani-vachana` to `gnani`. Install with `pip install gnani`. The Python import namespace (`gnani`) is unchanged.

## [0.5.1] - 2026-06-23

### Removed

- **`language` parameter from TTS** — removed `language` from `GnaniTTSRealtimeClient.synthesize()`, `synthesize_events()`, and `synthesize_and_collect()`. TTS no longer accepts a language parameter.
- **`DEFAULT_LANGUAGE` and `SUPPORTED_LANGUAGES` constants** — removed from `gnani.tts` exports.

### Changed

- **STT documentation** — clarified that only REST and Streaming (WebSocket) modes are integrated; no batch STT. Added PCM specification details with link to [STT Realtime — PCM Specification](https://docs.gnani.ai/api/STT/stt-websocket#pcm-specification).

## [0.4.3] - 2026-05-31

### Removed

- **`organization_id` and `user_id` parameters** — removed from `GnaniSTTClient`. Authentication now requires only `api_key` (via constructor or `GNANI_API_KEY` env var). The `X-Organization-ID` and `X-API-User-ID` headers are no longer sent.

## [0.4.1] - 2026-05-31
- **Removing the user_id and organization_id** — removing the organization_id and user_id

## [0.4.0] - 2026-05-22

### Fixed

- **SSE streaming WAV output** — each SSE chunk from the server is a complete WAV file; the SDK now strips per-chunk WAV headers and reassembles a single valid WAV. Previously, concatenated chunks produced a broken multi-header file with no playable audio.
- **WebSocket streaming WAV output** — same per-chunk WAV header stripping applied to the WebSocket client (`GnaniTTSRealtimeClient`). `synthesize()` now yields raw PCM and `synthesize_and_collect()` returns a valid WAV file.

### Removed

- **`vachana-voice-v2` model** — removed entirely along with all legacy v2 voices (`sia`, `raju`, `kanika`, `nikita`, `ravan`, `simran`, `karan`, `neha`).
- **`vachana-voice-v1` model** — removed from `SUPPORTED_MODELS`.
- **Language-specific v3 voices** — removed 320 language-specific voices. Only the 6 primary voices remain.
- `LEGACY_V2_VOICES` and `V3_VOICES` constants removed from exports.

### Changed

- `SUPPORTED_VOICES` now contains only 6 voices: `Karan`, `Simran`, `Nara`, `Riya`, `Viraj`, `Raju`.
- `SUPPORTED_MODELS` now contains only `vachana-voice-v3`.
- `SUPPORTED_LANGUAGES` reduced to 10 languages: Assamese, Bengali, English, Hindi, Kannada, Malayalam, Marathi, Odia, Tamil, Telugu.

## [0.3.0] - 2026-05-21

### Added

- **22 TTS languages** — Assamese, Bengali, Bodo, Dogri, Gujarati, Hindi, Kannada, Kashmiri, Konkani, Maithili, Malayalam, Manipuri, Marathi, Nepali, Odia, Punjabi, Sanskrit, Santhali, Sindhi, Tamil, Telugu, Urdu.
- **23 STT languages** — expanded from 10 to 23 languages with Assamese, Bodo, Dogri, Kashmiri, Konkani, Maithili, Manipuri, Nepali, Odia, Sanskrit, Santhali, Sindhi, and Urdu.
- `SUPPORTED_LANGUAGES` constant exported from `gnani.tts` for TTS language validation.

### Changed

- **Default TTS model** set to `vachana-voice-v3`.
- **Default TTS voice** changed from `"sia"` to `"Karan"`.
- `AUTO_DETECT_LANGUAGES` dynamically built from the supported language set.

## [0.2.2] - 2026-04-27

### Added

- **`output_file` parameter** on all TTS `synthesize` methods — pass a file path (str or `Path`) to save the synthesised audio directly to disk.
  - `GnaniTTSClient.synthesize()` — writes the full audio after download.
  - `GnaniTTSStreamClient.synthesize_stream()` — streams each chunk to the file as it arrives.
  - `GnaniTTSStreamClient.synthesize()` — writes the collected audio after all chunks are received.
  - `GnaniTTSRealtimeClient.synthesize_and_collect()` — writes the collected audio after the WebSocket stream completes.
- Internal `_save_audio` helper for consistent file writing with automatic parent-directory creation.
- **`language` parameter** on `GnaniTTSRealtimeClient.synthesize()` and `synthesize_and_collect()` — specify the language/locale for WebSocket TTS (defaults to `"IND-IN"`).
- `DEFAULT_LANGUAGE` constant (`"IND-IN"`) exported from `gnani.tts`.
- **`synthesize_events()`** method on `GnaniTTSRealtimeClient` — yields typed `TTSStreamEvent` objects (`TTSStartEvent`, `TTSAudioChunkEvent`, `TTSCompletedEvent`) with full metadata (`request_id`, `chunk_index`, `is_final`).
- `TTSStartEvent` dataclass for the stream-started notification (includes `request_id`).

### Changed

- **WebSocket TTS message parsing** — the server sends JSON text frames (`type: "start"`, `"audio"`, `"complete"`, `"error"`), not raw binary. `synthesize()` now decodes the base64 `data.audio` field from each `"audio"` frame and yields the raw bytes. Previously the code expected binary WebSocket frames and silently dropped all messages.
- **WebSocket TTS request body** now always includes `voice` and `language` as top-level fields (previously `voice` was omitted when `speaker_embedding` was provided). The body now matches the `wss://api.vachana.ai/api/v1/tts` contract: `{ text, voice, language, model, audio_config }`.
- `TTSAudioChunkEvent` now includes an `is_final` field.
- `TTSCompletedEvent` now includes a `request_id` field.

## [0.2.1] - 2026-04-20

### Added

- **Text-to-Speech (REST)** via `GnaniTTSClient` — synchronous synthesis returning complete audio bytes from `POST /api/v1/tts/inference`.
- **Text-to-Speech (Streaming)** via `GnaniTTSStreamClient` — SSE-based streaming that yields audio chunks as they are generated from `POST /api/v1/tts/sse`.
- **Text-to-Speech (Realtime)** via `GnaniTTSRealtimeClient` — async WebSocket client that streams audio with the lowest latency over `wss://api.vachana.ai/api/v1/tts`.
- `AudioConfig` dataclass for configuring sample rate, encoding, container, channels, sample width, and MP3 bitrate.
- `SpeakerEmbedding` dataclass for voice cloning support (overrides the `voice` parameter).
- `TTSAudioChunkEvent` and `TTSCompletedEvent` typed dataclasses for realtime stream events.
- New `gnani.tts` sub-package with its own exception hierarchy: `GnaniTTSError`, `AuthenticationError`, `APIError`, `StreamConnectionError`, `StreamClosedError`, `StreamError`.
- Constants: `SUPPORTED_VOICES`, `SUPPORTED_ENCODINGS`, `SUPPORTED_CONTAINERS`, `SUPPORTED_BITRATES`, `SUPPORTED_MODELS`, `DEFAULT_MODEL`.
- `gnani/__init__.py` now re-exports both `gnani.stt` and `gnani.tts` sub-packages.

## [0.2.0] - 2026-04-16

### Added

- **Realtime WebSocket streaming** via `GnaniSTTStreamClient` — stream raw PCM audio and receive live transcription events over `wss://api.vachana.ai/stt/v3/stream`.
- Typed event dataclasses: `StreamConnectedEvent`, `StreamProcessingEvent`, `StreamTranscriptEvent`, `StreamErrorEvent`.
- Async context manager and async iterator support for the streaming client.
- `stream_audio()` high-level helper with callback support for transcript, processing, and error events.
- Support for 8 kHz and 16 kHz audio sample rates in streaming mode.
- Auto-detect language mode via `GnaniSTTStreamClient.AUTO_DETECT`.
- New exceptions: `StreamConnectionError`, `StreamClosedError`, `StreamError`.
- `STREAM_SUPPORTED_LANGUAGES`, `SAMPLE_RATE_16K`, `SAMPLE_RATE_8K`, `STREAM_CHUNK_BYTES`, `STREAM_CHUNK_SAMPLES` constants.

### Changed

- Bumped version from `0.1.3` to `0.2.0`.
- Added `websockets>=12.0` as a dependency.
- Updated `README.md` with comprehensive realtime streaming documentation, event types reference, and error handling guide.

## [0.1.3] - 2025-12-26

### Added

- Initial public release of the `gnani` (formerly `gnani-vachana`) Python SDK.
- `GnaniSTTClient` for REST-based file transcription.
- Support for 10 Indian languages with multilingual auto-detection.
- `transcribe()` and `transcribe_bytes()` methods.
- Header-based authentication with environment variable fallback.
- Custom exceptions: `GnaniSTTError`, `AuthenticationError`, `InvalidAudioError`, `APIError`.
- GitHub Actions workflow for PyPI publishing.

[Unreleased]: https://github.com/Gnani-AI-Mintlify/Gnani-Vachana/compare/v0.7.1...HEAD
[0.7.1]: https://github.com/Gnani-AI-Mintlify/Gnani-Vachana/compare/v0.7.0...v0.7.1
[0.7.0]: https://github.com/Gnani-AI-Mintlify/Gnani-Vachana/compare/v0.6.0...v0.7.0
[0.6.0]: https://github.com/Gnani-AI-Mintlify/Gnani-Vachana/compare/v0.5.1...v0.6.0
[0.4.3]: https://github.com/Gnani-AI-Mintlify/Gnani-Vachana/compare/v0.4.1...v0.4.3
[0.4.1]: https://github.com/Gnani-AI-Mintlify/Gnani-Vachana/compare/v0.4.0...v0.4.1
[0.4.0]: https://github.com/Gnani-AI-Mintlify/Gnani-Vachana/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/Gnani-AI-Mintlify/Gnani-Vachana/compare/v0.2.2...v0.3.0
[0.2.2]: https://github.com/Gnani-AI-Mintlify/Gnani-Vachana/compare/v0.2.1...v0.2.2
[0.2.1]: https://github.com/Gnani-AI-Mintlify/Gnani-Vachana/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/Gnani-AI-Mintlify/Gnani-Vachana/compare/v0.1.3...v0.2.0
[0.1.3]: https://github.com/Gnani-AI-Mintlify/Gnani-Vachana/releases/tag/v0.1.3
