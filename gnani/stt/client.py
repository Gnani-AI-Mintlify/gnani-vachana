"""Core client for the Gnani Speech-to-Text API (REST and Realtime WebSocket)."""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
from dataclasses import dataclass, field
from pathlib import Path
from types import TracebackType
from typing import TYPE_CHECKING, Any, BinaryIO, Callable, NamedTuple, Union, cast

import requests
import websockets

from gnani.log import logger, resolve_request_id
from gnani.stt._prisma import (
    INDIC_AUTO_LANGUAGE_CODE,
    PRISMA_V3_MODEL,
    StrList,
    build_bias,
    build_context,
    build_substitutions,
    check_format,
    is_prisma_v3,
    normalize_model,
    parse_candidates,
    parse_keywords,
    require_prisma_v3,
)
from gnani.stt.exceptions import (
    APIError,
    AuthenticationError,
    InvalidAudioError,
    StreamClosedError,
    StreamConnectionError,
    StreamError,
)

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

SUPPORTED_LANGUAGES = {
    "en-IN": "English (India)",
    "hi-IN": "Hindi",
    "gu-IN": "Gujarati",
    "ta-IN": "Tamil",
    "kn-IN": "Kannada",
    "te-IN": "Telugu",
    "mr-IN": "Marathi",
    "bn-IN": "Bengali",
    "ml-IN": "Malayalam",
    "pa-IN": "Punjabi",
}

STREAM_SUPPORTED_LANGUAGES = {
    "bn-IN": "Bengali",
    "en-IN": "English (India)",
    "gu-IN": "Gujarati",
    "hi-IN": "Hindi",
    "kn-IN": "Kannada",
    "ml-IN": "Malayalam",
    "mr-IN": "Marathi",
    "pa-IN": "Punjabi",
    "ta-IN": "Tamil",
    "te-IN": "Telugu",
}

SUPPORTED_EXTENSIONS = {".wav", ".mp3", ".flac", ".ogg", ".m4a", ".aac"}

DEFAULT_BASE_URL = "https://api.vachana.ai"
STT_ENDPOINT = "/stt/v3"
STT_STREAM_ENDPOINT = "/stt/v3/stream"

SAMPLE_RATE_16K = 16_000
SAMPLE_RATE_8K = 8_000
SAMPLE_RATE_44K = 44_100
SAMPLE_RATE_48K = 48_000
# Sample rates accepted by the Realtime WebSocket (x-sample-rate header).
# See https://docs.gnani.ai/api/STT/stt-websocket (Connection Headers).
STREAM_SUPPORTED_SAMPLE_RATES = (
    SAMPLE_RATE_8K,
    SAMPLE_RATE_16K,
    SAMPLE_RATE_44K,
    SAMPLE_RATE_48K,
)
STREAM_CHUNK_SAMPLES = 512
STREAM_CHUNK_BYTES = STREAM_CHUNK_SAMPLES * 2  # 16-bit = 2 bytes per sample


class StreamTuningOption(NamedTuple):
    """One VAD tuning option of the Realtime WebSocket: header, range and type."""

    header: str
    minimum: float
    maximum: float
    kind: type  # ``int`` or ``float``


# VAD tuning options of a Realtime session, in the order the docs list them.
# They are connection headers, fixed for the life of the connection; omitting one
# leaves the server default. Types and ranges are the same as in the LiveKit and
# Pipecat plugins. See https://docs.gnani.ai/api/STT/stt-websocket.
STREAM_TUNING_OPTIONS: dict[str, StreamTuningOption] = {
    "vad_threshold": StreamTuningOption("x-vad-threshold", 0.0, 1.0, float),
    "min_silence_ms": StreamTuningOption("x-min-silence-ms", 100, 2000, int),
    "min_speech_ms": StreamTuningOption("x-min-speech-ms", 50, 2000, int),
    "min_segment_ms": StreamTuningOption("x-min-segment-ms", 100, 1000, int),
    "max_speech_s": StreamTuningOption("x-max-speech-s", 5.0, 120.0, float),
    "idle_timeout_sec": StreamTuningOption("x-idle-timeout-sec", 5, 900, int),
}


def validate_stream_tuning(name: str, value: float | None) -> None:
    """Check one VAD tuning option. ``None`` (omitted) is always valid.

    Raises
    ------
    ValueError
        If ``name`` is not a tuning option, or ``value`` has the wrong type
        (a ``bool`` is never accepted) or is outside the allowed range.
    """
    option = STREAM_TUNING_OPTIONS.get(name)
    if option is None:
        raise ValueError(f"Unknown tuning option '{name}'")
    if value is None:
        return
    if option.kind is int:
        valid_type = isinstance(value, int) and not isinstance(value, bool)
        type_name = "an integer"
    else:
        valid_type = isinstance(value, (int, float)) and not isinstance(value, bool)
        type_name = "a number"
    if not valid_type:
        raise ValueError(f"{name} must be {type_name}, got {value!r}")
    if not option.minimum <= value <= option.maximum:
        raise ValueError(
            f"{name} must be between {option.minimum} and {option.maximum}, got {value}"
        )


def _validate_language_code(
    language_code: str, model: str | None, supported: dict[str, str]
) -> None:
    """Validate one ``language_code``.

    Accepts a single supported BCP-47 code (e.g. ``"hi-IN"``), or
    ``"indic-auto"`` with ``model="prisma-v3.0"``.
    """
    if language_code in supported:
        return
    if language_code == INDIC_AUTO_LANGUAGE_CODE:
        if is_prisma_v3(model):
            return
        raise ValueError(
            f"language_code={INDIC_AUTO_LANGUAGE_CODE!r} needs model={PRISMA_V3_MODEL!r}"
        )
    extra = f", or {INDIC_AUTO_LANGUAGE_CODE!r}" if is_prisma_v3(model) else ""
    raise ValueError(
        f"Unsupported language_code '{language_code}'. "
        f"Choose from: {', '.join(sorted(supported))}{extra}"
    )


def _split_languages(language_code: str) -> list[str]:
    """2 or more distinct supported codes from a comma-separated ``language_code`` (Prisma
    v2.5 REST only), or ``[]`` for a single code. Anything else that has a comma raises.
    The service runs one recognition per language and sets no upper limit."""
    if "," not in language_code:
        return []
    codes = [c.strip() for c in language_code.split(",") if c.strip()]
    bad = [c for c in codes if c not in SUPPORTED_LANGUAGES]
    if bad or len(set(codes)) != len(codes) or len(codes) < 2:
        raise ValueError(
            "language_code takes 2 or more distinct supported codes separated by commas "
            f"(got {language_code!r}). Choose from: {', '.join(sorted(SUPPORTED_LANGUAGES))}"
        )
    return codes


def _resolve_candidates(
    value: StrList, language_code: str, model: str | None, supported: dict[str, str]
) -> list[str]:
    """Candidate languages: prisma-v3.0 only, and only with ``indic-auto``."""
    if value is None or (isinstance(value, str) and not value.strip()):
        return []
    require_prisma_v3(model, language_candidates=value)
    if language_code != INDIC_AUTO_LANGUAGE_CODE:
        # The API would silently drop them and force language_code instead.
        raise ValueError(
            f"language_candidates only apply with language_code={INDIC_AUTO_LANGUAGE_CODE!r} "
            f"(got {language_code!r})"
        )
    return parse_candidates(value, supported)


def _ws_header_kwargs(headers: dict[str, str]) -> dict[str, Any]:
    """Return the correct ``connect()`` header kwarg for the installed websockets.

    websockets >= 13 renamed the ``extra_headers`` argument to
    ``additional_headers``. Support both so the SDK works across versions,
    e.g. when another dependency pins ``websockets < 13``.
    """
    try:
        major = int(websockets.__version__.split(".", 1)[0])
    except (AttributeError, ValueError):
        major = 13
    key = "additional_headers" if major >= 13 else "extra_headers"
    return {key: headers}


# ---------------------------------------------------------------------------
# Dataclasses for structured streaming responses
# ---------------------------------------------------------------------------


@dataclass
class StreamConnectedEvent:
    """Received once immediately after the WebSocket handshake succeeds.

    Attributes
    ----------
    message : str
        Human-readable status from the server.
    timestamp : str
        ISO-8601 timestamp of the event.
    sample_rate : int
        Negotiated audio sample rate in Hz.
    chunk_size : int
        Expected chunk size in samples.
    raw : dict[str, Any]
        The full raw JSON payload from the server.
    """

    message: str
    timestamp: str
    sample_rate: int
    chunk_size: int
    raw: dict[str, Any] = field(repr=False)


@dataclass
class StreamProcessingEvent:
    """Emitted when VAD detects end-of-speech and transcription has begun.

    Attributes
    ----------
    timestamp : str
        ISO-8601 timestamp of the event.
    raw : dict[str, Any]
        The full raw JSON payload from the server.
    """

    timestamp: str
    raw: dict[str, Any] = field(repr=False)


@dataclass
class StreamTranscriptEvent:
    """Contains the transcribed text for a completed speech segment.

    Attributes
    ----------
    text : str
        The transcribed text.
    audio_duration_ms : int
        Duration of the audio segment in milliseconds.
    segment_id : str
        Unique identifier for this speech segment.
    segment_index : str
        Ordinal index of this segment within the session.
    latency : int
        Server-side processing latency in milliseconds.
    timestamp : str
        ISO-8601 timestamp of the event.
    raw : dict[str, Any]
        The full raw JSON payload from the server.
    detected_language_code : str | None
        ``prisma-v3.0`` only: the language of this utterance, judged from the
        script of its text (e.g. ``"ta-IN"``). ``None`` for other models and
        for empty text.
    """

    text: str
    audio_duration_ms: int
    segment_id: str
    segment_index: str
    latency: int
    timestamp: str
    raw: dict[str, Any] = field(repr=False)
    detected_language_code: str | None = None


@dataclass
class StreamErrorEvent:
    """Received when the server encounters an error.

    Attributes
    ----------
    message : str
        Human-readable error description.
    timestamp : str
        ISO-8601 timestamp of the event.
    raw : dict[str, Any]
        The full raw JSON payload from the server.
    """

    message: str
    timestamp: str
    raw: dict[str, Any] = field(repr=False)


StreamEvent = Union[
    StreamConnectedEvent,
    StreamProcessingEvent,
    StreamTranscriptEvent,
    StreamErrorEvent,
]


def _build_rest_form(
    language_code: str,
    *,
    model: str | None,
    format: str,
    itn_native_numerals: bool,
    language_candidates: StrList,
    keywords: StrList,
    topic: str | None,
    previous_text: str | None,
    speaker_names: StrList,
    substitutions: Any = None,
    bias_words: StrList = None,
    bias_score: float | None = None,
) -> dict[str, Any]:
    """Validate REST options and return the ``POST /stt/v3`` form fields."""
    model = normalize_model(model)
    multi = _split_languages(language_code) if not is_prisma_v3(model) else []
    if not multi:
        _validate_language_code(language_code, model, SUPPORTED_LANGUAGES)
    check_format(format, model)
    candidates = _resolve_candidates(language_candidates, language_code, model, SUPPORTED_LANGUAGES)
    require_prisma_v3(
        model,
        keywords=keywords,
        topic=topic,
        previous_text=previous_text,
        speaker_names=speaker_names,
    )

    rules = build_substitutions(substitutions)
    words, score = build_bias(bias_words, bias_score)

    data: dict[str, Any] = {"language_code": language_code, "format": format}
    if multi:
        # Prisma v2.5: several languages go in language_code and again in multi_lang_codes.
        data["language_code"] = data["multi_lang_codes"] = ",".join(multi)
    if rules:
        data["enable_substitution"] = "true"
        data["substitution_map"] = json.dumps(rules, ensure_ascii=False)
    if words:
        data["bias_list"] = json.dumps(words, ensure_ascii=False)
    if score is not None:
        data["bias_score"] = str(score)
    if model:
        data["model"] = model
    if itn_native_numerals:
        data["itn_native_numerals"] = "true"
    if candidates:
        data["multi_lang_codes"] = ",".join(candidates)
    if is_prisma_v3(model):
        ctx = build_context(
            keywords=keywords,
            topic=topic,
            previous_text=previous_text,
            speaker_names=speaker_names,
        )
        for key, value in ctx.items():
            # Lists go as JSON arrays so an item may contain a comma.
            data[key] = json.dumps(value, ensure_ascii=False) if isinstance(value, list) else value
    return data


class GnaniSTTClient:
    """Client for Gnani's multilingual Speech-to-Text REST API.

    Parameters
    ----------
    api_key : str
        Your secret API key (``X-API-Key-ID``).
    base_url : str, optional
        Override the default API base URL.
    timeout : int, optional
        Request timeout in seconds. Defaults to 60.
    """

    def __init__(
        self,
        api_key: str | None = None,
        *,
        base_url: str = DEFAULT_BASE_URL,
        timeout: int = 60,
    ):
        resolved_key = api_key if api_key else os.getenv("GNANI_API_KEY", "")
        if not resolved_key:
            raise AuthenticationError(
                "api_key is required. "
                "Pass it directly or set the GNANI_API_KEY environment variable."
            )
        self.api_key = resolved_key
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout

    def _build_headers(self, request_id: str | None = None) -> dict[str, str]:
        return {
            "X-API-Key-ID": self.api_key,
            "X-API-Request-ID": resolve_request_id(request_id),
        }

    def transcribe(
        self,
        audio: Union[str, Path, BinaryIO],
        language_code: str = "en-IN",
        *,
        model: str | None = None,
        format: str = "verbatim",
        itn_native_numerals: bool = False,
        language_candidates: StrList = None,
        keywords: StrList = None,
        topic: str | None = None,
        previous_text: str | None = None,
        speaker_names: StrList = None,
        substitutions: Any = None,
        bias_words: StrList = None,
        bias_score: float | None = None,
        request_id: str | None = None,
    ) -> dict[str, Any]:
        """Transcribe an audio file using Gnani STT.

        Parameters
        ----------
        audio : str | Path | file-like
            Path to an audio file, or an open file-like object (binary mode).
        language_code : str
            BCP-47 style language code. See ``SUPPORTED_LANGUAGES`` for the
            full list. Defaults to ``"en-IN"``. With ``model="prisma-v3.0"``,
            ``"indic-auto"`` lets the model identify the language.
        model : str, optional
            STT model. Omit for the default model. ``"prisma-v3.0"`` is the
            multilingual model; it unlocks ``"indic-auto"``,
            ``language_candidates``, ``format="codemix"`` and the context
            options below. Audio is limited to 30 s per request.
        format : str
            ``"verbatim"`` (default) returns raw spoken-form output.
            ``"transcribe"`` enables Inverse Text Normalization (ITN):
            numbers, currency, dates, and phone numbers are written in
            their conventional form. Currently supported for ``hi-IN``
            and ``en-IN`` only (any language with ``prisma-v3.0``).
            ``"codemix"`` (``prisma-v3.0`` only) keeps English words in
            Latin script and numbers as native words. ``"transliterate"``
            (``prisma-v3.0`` only) writes the speech in Latin letters.
        itn_native_numerals : bool
            When ``format="transcribe"``, set ``True`` to render digits in
            the native script of the target language (e.g. ``₹५,०००``
            instead of ``₹5,000`` for Hindi). Has no effect when
            ``format="verbatim"``, or with ``prisma-v3.0``. Defaults to ``False``.
        language_candidates : list[str] | str, optional
            ``prisma-v3.0`` with ``language_code="indic-auto"`` only: 2-4
            languages the audio is likely in (e.g. ``["hi-IN", "en-IN"]``).
            A hint, not a limit: one transcript comes back, in the language
            actually heard.
        keywords : list[str] | str, optional
            ``prisma-v3.0`` only. Words or short phrases to favour (names,
            brands, product terms), up to 200.
        topic : str, optional
            ``prisma-v3.0`` only. What the recording is about, up to 1,600 characters.
        previous_text : str, optional
            ``prisma-v3.0`` only. Transcript of the clip just before this one,
            for a long recording sent in pieces (the last 600 characters are used).
        speaker_names : list[str] | str, optional
            ``prisma-v3.0`` only. 1-4 names that may be spoken.

            Any combination of ``keywords``, ``topic``, ``previous_text`` and
            ``speaker_names`` is accepted.
        substitutions : list[dict] | str, optional
            Find-and-replace applied to the transcript: 1-10 rules of
            ``{"patterns": ["h d f c", "hdfc"], "replacement": "HDFC"}``. Whole
            words, case-insensitive. Any model.
        bias_words : list[str] | str, optional
            Up to 100 words to favour (names, brands). With ``prisma-v3.0`` the
            server uses them as ``keywords``. Any model.
        bias_score : float, optional
            Boost strength for ``bias_words``: 0, 0.5, 1, 1.5 or 2.
        request_id : str, optional
            Custom request ID for tracking. Auto-generated if omitted.

        Returns
        -------
        dict
            The parsed JSON response from the API, containing at minimum
            ``success``, ``request_id``, and ``transcript``, plus response
            metadata such as ``model``, ``processing_time``, and
            ``end_to_end_latency``. With ``prisma-v3.0`` it also carries
            ``detected_language_code`` (judged from the transcript's script)
            and ``truncated: true`` when the transcript was cut short.

        Raises
        ------
        InvalidAudioError
            If the file extension is not supported or the file cannot be read.
        ValueError
            If an option is invalid, or is ``prisma-v3.0``-only and another
            model was chosen.
        APIError
            If the API returns a non-200 response.
        """
        data = _build_rest_form(
            language_code,
            model=model,
            format=format,
            itn_native_numerals=itn_native_numerals,
            language_candidates=language_candidates,
            keywords=keywords,
            topic=topic,
            previous_text=previous_text,
            speaker_names=speaker_names,
            substitutions=substitutions,
            bias_words=bias_words,
            bias_score=bias_score,
        )

        resolved_request_id = resolve_request_id(request_id)
        headers = self._build_headers(resolved_request_id)
        logger.info(
            "[STT REST] transcribe start | request_id=%s | language=%s",
            resolved_request_id,
            language_code,
        )
        file_handle: BinaryIO | None = None
        should_close = False

        try:
            if isinstance(audio, (str, Path)):
                path = Path(audio)
                if not path.exists():
                    raise InvalidAudioError(f"Audio file not found: {path}")
                if path.suffix.lower() not in SUPPORTED_EXTENSIONS:
                    raise InvalidAudioError(
                        f"Unsupported audio format '{path.suffix}'. "
                        f"Supported: {', '.join(sorted(SUPPORTED_EXTENSIONS))}"
                    )
                file_handle = open(path, "rb")  # noqa: SIM115
                should_close = True
            else:
                file_handle = audio

            url = f"{self.base_url}{STT_ENDPOINT}"
            files = {"audio_file": file_handle}
            response = requests.post(
                url,
                headers=headers,
                files=files,
                data=data,
                timeout=self.timeout,
            )
        finally:
            if should_close and file_handle is not None:
                file_handle.close()

        if response.status_code != 200:
            logger.error(
                "[STT REST] transcribe failed | request_id=%s | status=%s",
                resolved_request_id,
                response.status_code,
            )
            raise APIError(response.status_code, response.text)

        logger.info(
            "[STT REST] transcribe complete | request_id=%s",
            resolved_request_id,
        )
        return cast("dict[str, Any]", response.json())

    def transcribe_bytes(
        self,
        audio_bytes: bytes,
        filename: str = "audio.wav",
        language_code: str = "en-IN",
        *,
        model: str | None = None,
        format: str = "verbatim",
        itn_native_numerals: bool = False,
        language_candidates: StrList = None,
        keywords: StrList = None,
        topic: str | None = None,
        previous_text: str | None = None,
        speaker_names: StrList = None,
        substitutions: Any = None,
        bias_words: StrList = None,
        bias_score: float | None = None,
        request_id: str | None = None,
    ) -> dict[str, Any]:
        """Transcribe raw audio bytes.

        Parameters
        ----------
        audio_bytes : bytes
            Raw audio content.
        filename : str
            Filename hint so the server can infer the format.
        language_code : str
            Target language code (``"indic-auto"`` with ``prisma-v3.0``).
        model, format, itn_native_numerals, language_candidates, keywords, \
        topic, previous_text, speaker_names, substitutions, bias_words, bias_score
            As for :meth:`transcribe`.
        request_id : str, optional
            Custom request ID.

        Returns
        -------
        dict
            Parsed JSON response from the API.
        """
        data = _build_rest_form(
            language_code,
            model=model,
            format=format,
            itn_native_numerals=itn_native_numerals,
            language_candidates=language_candidates,
            keywords=keywords,
            topic=topic,
            previous_text=previous_text,
            speaker_names=speaker_names,
            substitutions=substitutions,
            bias_words=bias_words,
            bias_score=bias_score,
        )

        resolved_request_id = resolve_request_id(request_id)
        headers = self._build_headers(resolved_request_id)
        logger.info(
            "[STT REST] transcribe_bytes start | request_id=%s | language=%s",
            resolved_request_id,
            language_code,
        )
        url = f"{self.base_url}{STT_ENDPOINT}"
        files = {"audio_file": (filename, audio_bytes)}
        response = requests.post(
            url,
            headers=headers,
            files=files,
            data=data,
            timeout=self.timeout,
        )

        if response.status_code != 200:
            logger.error(
                "[STT REST] transcribe_bytes failed | request_id=%s | status=%s",
                resolved_request_id,
                response.status_code,
            )
            raise APIError(response.status_code, response.text)

        logger.info(
            "[STT REST] transcribe_bytes complete | request_id=%s",
            resolved_request_id,
        )
        return cast("dict[str, Any]", response.json())

    @staticmethod
    def supported_languages() -> dict[str, str]:
        """Return a mapping of supported language codes to their names."""
        return dict(SUPPORTED_LANGUAGES)


# ---------------------------------------------------------------------------
# Realtime (WebSocket) streaming client
# ---------------------------------------------------------------------------


def _parse_stream_message(data: str) -> StreamEvent:
    """Parse a JSON message from the STT stream into a typed dataclass."""
    payload: dict[str, Any] = json.loads(data)
    msg_type = payload.get("type", "")

    if msg_type == "connected":
        config = payload.get("config", {})
        return StreamConnectedEvent(
            message=payload.get("message", ""),
            timestamp=payload.get("timestamp", ""),
            sample_rate=config.get("sample_rate", SAMPLE_RATE_16K),
            chunk_size=config.get("chunk_size", STREAM_CHUNK_SAMPLES),
            raw=payload,
        )
    elif msg_type == "processing":
        return StreamProcessingEvent(
            timestamp=payload.get("timestamp", ""),
            raw=payload,
        )
    elif msg_type == "transcript":
        return StreamTranscriptEvent(
            text=payload.get("text", ""),
            audio_duration_ms=payload.get("audio_duration_ms", 0),
            segment_id=payload.get("segment_id", ""),
            segment_index=payload.get("segment_index", ""),
            latency=payload.get("latency", 0),
            timestamp=payload.get("timestamp", ""),
            raw=payload,
            detected_language_code=payload.get("detected_language_code"),
        )
    elif msg_type == "error":
        return StreamErrorEvent(
            message=payload.get("message", ""),
            timestamp=payload.get("timestamp", ""),
            raw=payload,
        )
    elif msg_type in ("speech_start", "speech_end", "vad_start", "vad_end"):
        # Informational VAD lifecycle events — treat as processing signals.
        return StreamProcessingEvent(
            timestamp=payload.get("timestamp", ""),
            raw=payload,
        )
    else:
        return StreamErrorEvent(
            message=f"Unknown message type: {msg_type}",
            timestamp=payload.get("timestamp", ""),
            raw=payload,
        )


class GnaniSTTStreamClient:
    """Async client for Gnani's Realtime Speech-to-Text WebSocket API.

    Streams raw PCM audio to the server and receives live transcription
    events as speech segments are detected by server-side VAD.

    Parameters
    ----------
    api_key : str
        Your API key (sent as ``x-api-key-id`` header).
    language_code : str
        BCP-47 language code for transcription (e.g. ``"hi-IN"``).
        Defaults to ``"en-IN"``. With ``model="prisma-v3.0"``,
        ``"indic-auto"`` lets the model identify the language of each utterance.
    model : str, optional
        STT model, sent as ``x-model``. Omit for the default model.
        ``"prisma-v3.0"`` unlocks ``"indic-auto"``, ``language_candidates`` and
        ``keywords``, and adds ``detected_language_code`` to each transcript.
    language_candidates : list[str] | str, optional
        ``prisma-v3.0`` with ``language_code="indic-auto"`` only: 2-4 languages
        the speaker is likely to use (e.g. ``["hi-IN", "en-IN"]``). A hint, not
        a limit.
    keywords : list[str] | str, optional
        ``prisma-v3.0`` only. Words or short phrases to favour, up to 200.
    topic : str, optional
        ``prisma-v3.0`` only. What the conversation is about, up to 1,600 characters.
    previous_text : str, optional
        ``prisma-v3.0`` only. Text that came just before this session (the last
        600 characters are used).
    speaker_names : list[str] | str, optional
        ``prisma-v3.0`` only. 1-4 names that may be spoken.
    substitutions : list[dict] | str, optional
        Find-and-replace applied to every transcript: 1-10 rules of
        ``{"patterns": ["h d f c"], "replacement": "HDFC"}``. Sent as
        ``x-enable-substitution`` and ``x-substitution-map``. Any model.
    bias_words : list[str] | str, optional
        Up to 100 words to favour, sent as ``x-bias-list``. Any model.
    bias_score : float, optional
        Boost strength for ``bias_words`` (``x-bias-score``): 0, 0.5, 1, 1.5 or 2.
    sample_rate : int
        Audio sample rate in Hz. One of ``8000``, ``16000``, ``44100``, or
        ``48000``. Defaults to ``16000``. Note the PCM frame spec (512 samples
        / 1024 bytes) is defined for 8 kHz and 16 kHz.
    base_url : str, optional
        Override the default WebSocket base URL.
    format : str, optional
        Sent as ``x-format``. ``"verbatim"`` (no ITN) or ``"transcribe"``
        (ITN on). Omitted (default): the server decides, which means ITN on for
        ``hi-IN`` and ``en-IN`` and off for every other language.
        ``"codemix"`` and ``"transliterate"`` need ``model="prisma-v3.0"``.
    enable_itn : bool
        Sent as ``x-enable-itn``. Turns ITN on when ``format`` is omitted, e.g.
        for a language other than Hindi or English. Ignored when ``format`` is
        given. Defaults to ``False``.
    itn_native_numerals : bool
        Sent as ``x-itn-native-numerals``. Whenever ITN runs, render digits in
        the native script (e.g. ``₹५,०००``). Does not turn ITN on by itself.
    vad_threshold : float, optional
        Sent as ``x-vad-threshold``, ``0.0`` to ``1.0`` (server default ``0.7``).
        Speech-probability threshold: higher rejects more noise but may miss soft
        speech, lower catches soft speech but may false-trigger.
    min_silence_ms : int, optional
        Sent as ``x-min-silence-ms``, ``100`` to ``2000`` (server default ``500``).
        Silence after speech before a segment is closed and transcribed. The main
        latency knob: lower is faster but may split a sentence at a pause.
    min_speech_ms : int, optional
        Sent as ``x-min-speech-ms``, ``50`` to ``2000`` (server default ``100``,
        ``200`` at 8 kHz). Speech required before a segment opens; raise it in
        noisy environments.
    min_segment_ms : int, optional
        Sent as ``x-min-segment-ms``, ``100`` to ``1000`` (server default ``120``).
        Shorter segments are discarded without a transcript.
    max_speech_s : float, optional
        Sent as ``x-max-speech-s``, ``5.0`` to ``120.0`` (server default: no
        limit). Longest a single segment may run before it is cut.
    idle_timeout_sec : int, optional
        Sent as ``x-idle-timeout-sec``, ``5`` to ``900`` (server default ``60``).
        Seconds without speech before the server ends the session.

        The six options above are fixed for the life of the connection; omit one
        to keep the server default. Out-of-range values raise ``ValueError``.

    Examples
    --------
    Basic usage with an async context manager::

        async with GnaniSTTStreamClient(api_key="key") as stream:
            async for event in stream:
                if isinstance(event, StreamTranscriptEvent):
                    print(event.text)

    Sending audio from a file::

        async with GnaniSTTStreamClient(api_key="key") as stream:
            with open("audio.pcm", "rb") as f:
                while chunk := f.read(1024):
                    await stream.send_audio(chunk)
                    await asyncio.sleep(0.032)  # ~real-time pacing
            results = await stream.close()
    """

    def __init__(
        self,
        api_key: str | None = None,
        language_code: str = "en-IN",
        *,
        model: str | None = None,
        language_candidates: StrList = None,
        keywords: StrList = None,
        topic: str | None = None,
        previous_text: str | None = None,
        speaker_names: StrList = None,
        substitutions: Any = None,
        bias_words: StrList = None,
        bias_score: float | None = None,
        sample_rate: int = SAMPLE_RATE_16K,
        base_url: str = DEFAULT_BASE_URL,
        format: str | None = None,
        enable_itn: bool = False,
        itn_native_numerals: bool = False,
        vad_threshold: float | None = None,
        min_silence_ms: int | None = None,
        min_speech_ms: int | None = None,
        min_segment_ms: int | None = None,
        max_speech_s: float | None = None,
        idle_timeout_sec: int | None = None,
    ):
        resolved_key = api_key if api_key else os.getenv("GNANI_API_KEY", "")
        if not resolved_key:
            raise AuthenticationError(
                "api_key is required. Pass it directly or set the "
                "GNANI_API_KEY environment variable."
            )
        self.api_key = resolved_key

        tuning = {
            "vad_threshold": vad_threshold,
            "min_silence_ms": min_silence_ms,
            "min_speech_ms": min_speech_ms,
            "min_segment_ms": min_segment_ms,
            "max_speech_s": max_speech_s,
            "idle_timeout_sec": idle_timeout_sec,
        }
        for name, value in tuning.items():
            validate_stream_tuning(name, value)
        self.vad_threshold = vad_threshold
        self.min_silence_ms = min_silence_ms
        self.min_speech_ms = min_speech_ms
        self.min_segment_ms = min_segment_ms
        self.max_speech_s = max_speech_s
        self.idle_timeout_sec = idle_timeout_sec

        if sample_rate not in STREAM_SUPPORTED_SAMPLE_RATES:
            allowed = ", ".join(str(r) for r in STREAM_SUPPORTED_SAMPLE_RATES)
            raise ValueError(f"sample_rate must be one of {allowed}, got {sample_rate}")

        model = normalize_model(model)
        _validate_language_code(language_code, model, STREAM_SUPPORTED_LANGUAGES)
        if format is not None:
            check_format(format, model)
        self.language_candidates = _resolve_candidates(
            language_candidates, language_code, model, STREAM_SUPPORTED_LANGUAGES
        )
        require_prisma_v3(
            model,
            keywords=keywords,
            topic=topic,
            previous_text=previous_text,
            speaker_names=speaker_names,
        )
        self.keywords = parse_keywords(keywords) if is_prisma_v3(model) else []
        # topic / previous_text / speaker_names, validated like REST (keywords kept above).
        self.context = (
            build_context(topic=topic, previous_text=previous_text, speaker_names=speaker_names)
            if is_prisma_v3(model)
            else {}
        )
        self.substitutions = build_substitutions(substitutions)
        self.bias_words, self.bias_score = build_bias(bias_words, bias_score)

        self.model = model
        self.language_code = language_code
        self.sample_rate = sample_rate
        self.format = format
        self.enable_itn = enable_itn
        self.itn_native_numerals = itn_native_numerals

        ws_scheme = "wss" if base_url.startswith("https") else "ws"
        host = base_url.replace("https://", "").replace("http://", "").rstrip("/")
        self._ws_url = f"{ws_scheme}://{host}{STT_STREAM_ENDPOINT}"

        self._ws: websockets.ClientConnection | None = None
        self._connected_event: StreamConnectedEvent | None = None
        self._receive_task: asyncio.Task | None = None
        self._events: asyncio.Queue[StreamEvent | None] = asyncio.Queue()
        self._transcripts: list[StreamTranscriptEvent] = []
        self._request_id: str | None = None

    @property
    def is_connected(self) -> bool:
        """``True`` if the WebSocket connection is open."""
        if self._ws is None:
            return False

        # websockets<=11 exposed `.open`; newer versions expose `.state`.
        if hasattr(self._ws, "open"):
            return bool(self._ws.open)
        if hasattr(self._ws, "closed"):
            return not bool(self._ws.closed)

        state = getattr(self._ws, "state", None)
        state_name = getattr(state, "name", None)
        if isinstance(state_name, str):
            return state_name.upper() == "OPEN"

        # Fallback for unknown client implementations.
        return True

    @property
    def connected_config(self) -> StreamConnectedEvent | None:
        """The ``connected`` event received after handshake, or ``None``."""
        return self._connected_event

    @property
    def transcripts(self) -> list[StreamTranscriptEvent]:
        """All transcript events received so far in this session."""
        return list(self._transcripts)

    # -- Connection lifecycle ------------------------------------------------

    def _build_headers(self, request_id: str) -> dict[str, str]:
        """Connection headers of the Realtime WebSocket for this client's options."""
        headers: dict[str, str] = {
            "x-api-key-id": self.api_key,
            "lang_code": self.language_code,
            "x-sample-rate": str(self.sample_rate),
            "x-api-request-id": request_id,
        }
        if self.model:
            headers["x-model"] = self.model
        if self.language_candidates:
            headers["x-language-candidates"] = ",".join(self.language_candidates)
        if self.keywords:
            # Header values must be ASCII, so non-Latin keywords go JSON-escaped.
            headers["x-keywords"] = json.dumps(self.keywords)
        # Request context: plain header names, no x- prefix. Text goes as is (the
        # server repairs UTF-8); name lists are JSON-escaped to stay ASCII.
        if "topic" in self.context:
            headers["topic"] = self.context["topic"]
        if "previous_text" in self.context:
            headers["previous_text"] = self.context["previous_text"]
        if "speaker_names" in self.context:
            headers["speaker_names"] = json.dumps(self.context["speaker_names"])
        if self.substitutions:
            headers["x-enable-substitution"] = "true"
            headers["x-substitution-map"] = json.dumps(self.substitutions)
        if self.bias_words:
            headers["x-bias-list"] = json.dumps(self.bias_words)
        if self.bias_score is not None:
            headers["x-bias-score"] = str(self.bias_score)
        # Omitting x-format leaves the choice to the server (ITN on for hi-IN and
        # en-IN), so an explicit "verbatim" must be sent to switch ITN off.
        if self.format is not None:
            headers["x-format"] = self.format
        if self.enable_itn:
            headers["x-enable-itn"] = "true"
        if self.itn_native_numerals:
            headers["x-itn-native-numerals"] = "true"
        # VAD tuning: only what the caller set; the rest keeps the server default.
        for name, option in STREAM_TUNING_OPTIONS.items():
            value = getattr(self, name)
            if value is not None:
                headers[option.header] = str(value)
        return headers

    async def connect(self, request_id: str | None = None) -> StreamConnectedEvent:
        """Open the WebSocket connection and wait for the ``connected`` event.

        Parameters
        ----------
        request_id : str, optional
            Custom request ID for tracking. Auto-generated if omitted.

        Returns
        -------
        StreamConnectedEvent
            The server's initial configuration message.

        Raises
        ------
        StreamConnectionError
            If the connection cannot be established.
        """
        self._request_id = resolve_request_id(request_id)
        logger.info(
            "[STT WS] connect start | request_id=%s | language=%s",
            self._request_id,
            self.language_code,
        )
        headers = self._build_headers(self._request_id)

        try:
            self._ws = await websockets.connect(
                self._ws_url,
                **_ws_header_kwargs(headers),
                ping_interval=20,
                ping_timeout=20,
                close_timeout=10,
            )
        except Exception as exc:
            logger.error(
                "[STT WS] connect failed | request_id=%s | error=%s",
                self._request_id,
                exc,
            )
            raise StreamConnectionError(f"Failed to connect to {self._ws_url}: {exc}") from exc

        self._transcripts.clear()
        self._events = asyncio.Queue()
        self._receive_task = asyncio.create_task(self._receive_loop())

        # Wait for the initial "connected" message
        first = await self._events.get()
        if isinstance(first, StreamConnectedEvent):
            self._connected_event = first
            logger.info(
                "[STT WS] connect complete | request_id=%s",
                self._request_id,
            )
            return first
        elif isinstance(first, StreamErrorEvent):
            logger.error(
                "[STT WS] connect failed | request_id=%s | error=%s",
                self._request_id,
                first.message,
            )
            await self._close_ws()
            raise StreamConnectionError(f"Server error on connect: {first.message}")
        else:
            logger.error(
                "[STT WS] connect failed | request_id=%s | error=unexpected first message",
                self._request_id,
            )
            await self._close_ws()
            raise StreamConnectionError("Unexpected first message from server")

    async def send_audio(self, audio_chunk: bytes) -> None:
        """Send a binary audio frame to the server.

        Each frame should be exactly **1024 bytes** (512 PCM 16-bit samples,
        corresponding to 32 ms at 16 kHz or 64 ms at 8 kHz). Frames should
        be sent at a steady real-time cadence for best VAD accuracy.

        Parameters
        ----------
        audio_chunk : bytes
            Raw PCM audio data (signed 16-bit little-endian, mono).

        Raises
        ------
        StreamClosedError
            If the connection is not open.
        """
        if not self.is_connected:
            raise StreamClosedError("Stream is not connected. Call connect() first.")
        ws = self._ws
        if ws is None:
            raise StreamClosedError("Stream is not connected. Call connect() first.")
        await ws.send(audio_chunk)

    async def close(self) -> list[StreamTranscriptEvent]:
        """Gracefully close the WebSocket connection.

        Returns
        -------
        list[StreamTranscriptEvent]
            All transcript events received during this session.
        """
        await self._close_ws()
        return list(self._transcripts)

    # -- Async iteration -----------------------------------------------------

    def events(self) -> AsyncIterator[StreamEvent]:
        """Return an async iterator over all incoming stream events.

        Yields each ``StreamConnectedEvent``, ``StreamProcessingEvent``,
        ``StreamTranscriptEvent``, or ``StreamErrorEvent`` as it arrives.
        Iteration ends when the connection closes.

        Usage::

            async for event in stream.events():
                if isinstance(event, StreamTranscriptEvent):
                    print(event.text)
        """
        return self._event_iterator()

    async def _event_iterator(self) -> AsyncIterator[StreamEvent]:
        while True:
            event = await self._events.get()
            if event is None:
                break
            yield event

    def __aiter__(self) -> AsyncIterator[StreamEvent]:
        """Iterate over stream events. Equivalent to ``stream.events()``."""
        return self._event_iterator()

    # -- Async context manager -----------------------------------------------

    async def __aenter__(self) -> GnaniSTTStreamClient:
        await self.connect()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        await self.close()

    # -- Callback-based convenience ------------------------------------------

    async def stream_audio(
        self,
        audio_source: AsyncIterator[bytes] | BinaryIO,
        *,
        on_transcript: Callable[[StreamTranscriptEvent], None] | None = None,
        on_processing: Callable[[StreamProcessingEvent], None] | None = None,
        on_error: Callable[[StreamErrorEvent], None] | None = None,
        chunk_size: int = STREAM_CHUNK_BYTES,
        realtime_pace: bool = True,
    ) -> list[StreamTranscriptEvent]:
        """Stream audio and collect transcripts with optional callbacks.

        This is a high-level convenience method that handles sending audio
        and consuming server events concurrently.

        Parameters
        ----------
        audio_source : AsyncIterator[bytes] | file-like
            An async iterator yielding audio chunks, or a synchronous
            file-like object opened in binary mode.
        on_transcript : callable, optional
            Called with each ``StreamTranscriptEvent``.
        on_processing : callable, optional
            Called with each ``StreamProcessingEvent``.
        on_error : callable, optional
            Called with each ``StreamErrorEvent``.
        chunk_size : int
            Bytes per audio frame. Defaults to 1024 (512 samples x 2 bytes).
        realtime_pace : bool
            If ``True`` (default), sleep between frames to approximate
            real-time audio pacing based on the configured sample rate.

        Returns
        -------
        list[StreamTranscriptEvent]
            All transcripts received during the stream.
        """
        if not self.is_connected:
            raise StreamClosedError("Stream is not connected. Call connect() first.")

        seconds_per_chunk = chunk_size / 2 / self.sample_rate

        async def _send() -> None:
            if hasattr(audio_source, "__aiter__"):
                async for chunk in audio_source:
                    if not self.is_connected:
                        break
                    await self.send_audio(chunk)
                    if realtime_pace:
                        await asyncio.sleep(seconds_per_chunk)
            else:
                while True:
                    chunk = audio_source.read(chunk_size)
                    if not chunk:
                        break
                    if not self.is_connected:
                        break
                    await self.send_audio(chunk)
                    if realtime_pace:
                        await asyncio.sleep(seconds_per_chunk)

        async def _receive() -> None:
            async for event in self.events():
                if isinstance(event, StreamTranscriptEvent) and on_transcript:
                    on_transcript(event)
                elif isinstance(event, StreamProcessingEvent) and on_processing:
                    on_processing(event)
                elif isinstance(event, StreamErrorEvent):
                    if on_error:
                        on_error(event)
                    else:
                        raise StreamError(event.message, event.timestamp)

        send_task = asyncio.create_task(_send())
        recv_task = asyncio.create_task(_receive())

        await send_task
        # Allow remaining server responses to arrive
        await asyncio.sleep(1.0)
        await self.close()
        recv_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await recv_task

        return list(self._transcripts)

    # -- Internal helpers ----------------------------------------------------

    async def _receive_loop(self) -> None:
        """Background task that reads messages from the WebSocket."""
        ws = self._ws
        if ws is None:
            return
        try:
            async for raw_msg in ws:
                if isinstance(raw_msg, str):
                    event = _parse_stream_message(raw_msg)
                    if isinstance(event, StreamTranscriptEvent):
                        self._transcripts.append(event)
                        logger.debug(
                            "[STT WS] transcript received | request_id=%s",
                            self._request_id,
                        )
                    await self._events.put(event)
        except websockets.ConnectionClosed:
            pass
        except Exception as exc:
            await self._events.put(
                StreamErrorEvent(
                    message=f"Receive error: {exc}",
                    timestamp="",
                    raw={"type": "error", "message": str(exc)},
                )
            )
        finally:
            await self._events.put(None)

    async def _close_ws(self) -> None:
        """Close the WebSocket and cancel the receive loop."""
        if self._receive_task and not self._receive_task.done():
            self._receive_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._receive_task
        if self._ws is not None:
            with contextlib.suppress(Exception):
                await self._ws.close()
            self._ws = None

    @staticmethod
    def supported_languages() -> dict[str, str]:
        """Return a mapping of supported streaming language codes to names."""
        return dict(STREAM_SUPPORTED_LANGUAGES)
