"""Request options for the ``prisma-v3.0`` STT model, shared by every STT client.

``prisma-v3.0`` is one multilingual model for all ten languages. It can identify
the language itself (``language_code="indic-auto"``), take 2-4 *candidate*
languages as a hint, write in a third output style (``codemix``), and accept
request context (``keywords``, ``topic``, ``previous_text``, ``speaker_names``).
None of that applies to the other models, so these options are refused with any
other ``model`` rather than silently ignored.

The limits mirror asr-server's (``tatva_output``) so a bad value fails here,
before any audio is uploaded, instead of as a 400 from the API.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping
from typing import Any, Union

PRISMA_V3_MODEL = "prisma-v3.0"
# "Let the model identify the language" on REST and streaming. Batch spells it
# "auto" and also accepts this.
INDIC_AUTO_LANGUAGE_CODE = "indic-auto"
# REST and streaming. "transliterate" writes Indic speech in Latin letters.
PRISMA_V3_FORMATS = ("verbatim", "transcribe", "codemix", "transliterate")
# Batch jobs: the controller's OutputFormat has no "transliterate".
PRISMA_V3_BATCH_FORMATS = ("verbatim", "transcribe", "codemix")

PRISMA_V3_MIN_CANDIDATES = 2
PRISMA_V3_MAX_CANDIDATES = 4
PRISMA_V3_MAX_KEYWORDS = 200
# Batch only: the controller still enforces a 30-character topic minimum.
PRISMA_V3_BATCH_TOPIC_MIN_CHARS = 30
PRISMA_V3_TOPIC_MAX_CHARS = 1600
PRISMA_V3_MAX_SPEAKER_NAMES = 4
# asr-server keeps only the last 600 characters of previous_text.
PRISMA_V3_PREVIOUS_KEEP_CHARS = 600

_TAG_MARKERS = ("<|", "|>")

# Word boosting (``bias_list`` / ``bias_score``) and find-and-replace
# (``enable_substitution`` / ``substitution_map``), shared by REST, streaming and batch.
BIAS_SCORES = (0.0, 0.5, 1.0, 1.5, 2.0)
MAX_BIAS_WORDS = 100
MAX_SUBSTITUTION_RULES = 10
MAX_SUBSTITUTION_PATTERN_CHARS = 200

# Batch only: the controller still refuses every other context shape. asr-server
# itself (REST and streaming) takes any combination of the four fields.
_BATCH_ALLOWED_CONTEXT = frozenset(
    {
        frozenset(),
        frozenset({"keywords"}),
        frozenset({"topic"}),
        frozenset({"topic", "keywords"}),
        frozenset({"speaker_names"}),
        frozenset({"previous_text"}),
    }
)

StrList = Union[str, Iterable[str], None]


def is_prisma_v3(model: str | None) -> bool:
    return (model or "").strip().lower() == PRISMA_V3_MODEL


def normalize_model(model: str | None) -> str | None:
    """Strip the name and use the canonical spelling of ``prisma-v3.0``."""
    if model is None:
        return None
    name = model.strip()
    if not name:
        return None
    return PRISMA_V3_MODEL if name.lower() == PRISMA_V3_MODEL else name


def require_prisma_v3(model: str | None, **options: Any) -> None:
    """Raise if any prisma-v3.0-only option is set for another model."""
    sent = [name for name, value in options.items() if value not in (None, "", [], ())]
    if sent and not is_prisma_v3(model):
        raise ValueError(
            f"{', '.join(sent)} {'is' if len(sent) == 1 else 'are'} only supported "
            f"with model={PRISMA_V3_MODEL!r} (got model={model!r})"
        )


def check_format(format: str, model: str | None) -> None:
    allowed: tuple[str, ...] = ("verbatim", "transcribe")
    if is_prisma_v3(model):
        allowed = PRISMA_V3_FORMATS
    if format not in allowed:
        hint = ""
        if format in PRISMA_V3_FORMATS:
            hint = f" ({format!r} needs model={PRISMA_V3_MODEL!r})"
        raise ValueError(
            f"format must be one of {', '.join(repr(a) for a in allowed)}, got {format!r}{hint}"
        )


def _to_list(field: str, value: StrList) -> list[str]:
    """A list, a JSON-array string, or a comma-separated string, trimmed."""
    if value is None:
        return []
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return []
        if text.startswith("["):
            try:
                parsed = json.loads(text)
            except json.JSONDecodeError as exc:
                raise ValueError(f"{field} must be a list of strings") from exc
            if not isinstance(parsed, list):
                raise ValueError(f"{field} must be a list of strings")
            items: list[Any] = parsed
        else:
            items = text.split(",")
    else:
        items = list(value)
    out: list[str] = []
    for item in items:
        if not isinstance(item, str):
            raise ValueError(f"{field} must be a list of strings")
        word = item.strip()
        if word and word not in out:
            out.append(word)
    return out


def _check_markers(field: str, *values: str) -> None:
    for v in values:
        if any(m in v for m in _TAG_MARKERS):
            raise ValueError(f"{field} must not contain '<|' or '|>'")


def parse_candidates(value: StrList, supported: Mapping[str, str]) -> list[str]:
    """2-4 distinct candidate languages, as BCP-47 codes (order kept)."""
    codes = _to_list("language_candidates", value)
    bad = [c for c in codes if c not in supported]
    if bad:
        raise ValueError(
            f"Unsupported language_candidates {', '.join(repr(b) for b in bad)}. "
            f"Choose from: {', '.join(sorted(supported))}"
        )
    if not PRISMA_V3_MIN_CANDIDATES <= len(codes) <= PRISMA_V3_MAX_CANDIDATES:
        raise ValueError(
            f"language_candidates takes {PRISMA_V3_MIN_CANDIDATES}-{PRISMA_V3_MAX_CANDIDATES} "
            f"distinct languages, got {len(codes)}. For one language, pass it as "
            f"language_code instead."
        )
    return codes


def parse_keywords(value: StrList) -> list[str]:
    words = _to_list("keywords", value)
    _check_markers("keywords", *words)
    if len(words) > PRISMA_V3_MAX_KEYWORDS:
        raise ValueError(
            f"keywords takes at most {PRISMA_V3_MAX_KEYWORDS} items, got {len(words)}"
        )
    return words


def build_context(
    *,
    keywords: StrList = None,
    topic: str | None = None,
    previous_text: str | None = None,
    speaker_names: StrList = None,
    batch: bool = False,
) -> dict[str, Any]:
    """Validate the context options and return only those that were set.

    REST and streaming take any combination, and any non-empty ``topic`` or
    ``previous_text``. ``batch=True`` applies the batch controller's stricter
    rules: one of five combinations and a 30-character minimum topic.
    """
    ctx: dict[str, Any] = {}
    words = parse_keywords(keywords)
    if words:
        ctx["keywords"] = words
    if topic is not None and topic.strip():
        t = topic.strip()
        _check_markers("topic", t)
        low = PRISMA_V3_BATCH_TOPIC_MIN_CHARS if batch else 1
        if not low <= len(t) <= PRISMA_V3_TOPIC_MAX_CHARS:
            raise ValueError(
                f"topic must be {low}-{PRISMA_V3_TOPIC_MAX_CHARS} characters, got {len(t)}"
            )
        ctx["topic"] = t
    if previous_text is not None and previous_text.strip():
        p = previous_text.strip()
        _check_markers("previous_text", p)
        ctx["previous_text"] = p[-PRISMA_V3_PREVIOUS_KEEP_CHARS:]
    names = _to_list("speaker_names", speaker_names)
    if names:
        _check_markers("speaker_names", *names)
        if len(names) > PRISMA_V3_MAX_SPEAKER_NAMES:
            raise ValueError(
                f"speaker_names takes at most {PRISMA_V3_MAX_SPEAKER_NAMES} names, "
                f"got {len(names)}"
            )
        if any("\n" in n or "\r" in n for n in names):
            raise ValueError("speaker_names must each be a single line")
        ctx["speaker_names"] = names
    if batch and frozenset(ctx) not in _BATCH_ALLOWED_CONTEXT:
        raise ValueError(
            "prisma-v3.0 accepts one of: keywords, topic, topic + keywords, "
            f"speaker_names, or previous_text (got {' + '.join(sorted(ctx))})"
        )
    return ctx


def build_bias(
    bias_words: StrList, bias_score: float | None
) -> tuple[list[str], float | None]:
    """Validate word boosting and return ``(words, score)``.

    ``bias_words`` is a list, a JSON-array string or a comma-separated string, up
    to 100 words. ``bias_score`` is one of 0, 0.5, 1, 1.5, 2 and needs words to boost.
    """
    words = _to_list("bias_words", bias_words)
    if len(words) > MAX_BIAS_WORDS:
        raise ValueError(f"bias_words takes at most {MAX_BIAS_WORDS} words, got {len(words)}")
    if bias_score is not None:
        if isinstance(bias_score, bool) or bias_score not in BIAS_SCORES:
            raise ValueError(f"bias_score must be one of {BIAS_SCORES}, got {bias_score!r}")
        if not words:
            raise ValueError("bias_score needs bias_words")
    return words, bias_score


def build_substitutions(rules: Any) -> list[dict[str, Any]]:
    """Validate find-and-replace rules and return them in the API's shape.

    ``rules`` is a list of ``{"patterns": [...], "replacement": "..."}`` (``patterns``
    may be one string), or that list as a JSON string. 1-10 rules; each pattern is up
    to 200 characters and may appear in one rule only. Empty input returns ``[]``.
    """
    if rules is None or rules == "" or rules == []:
        return []
    if isinstance(rules, str):
        try:
            rules = json.loads(rules)
        except json.JSONDecodeError as exc:
            raise ValueError("substitutions must be a list of rules") from exc
    if not isinstance(rules, (list, tuple)) or not rules:
        raise ValueError("substitutions must be a list of rules")
    if len(rules) > MAX_SUBSTITUTION_RULES:
        raise ValueError(
            f"substitutions takes at most {MAX_SUBSTITUTION_RULES} rules, got {len(rules)}"
        )
    out: list[dict[str, Any]] = []
    seen: dict[str, str] = {}
    for rule in rules:
        if not isinstance(rule, Mapping) or set(rule) != {"patterns", "replacement"}:
            raise ValueError(
                "each substitution needs exactly 'patterns' and 'replacement'"
            )
        patterns_in = rule["patterns"]
        if isinstance(patterns_in, str):
            patterns_in = [patterns_in]
        replacement = rule["replacement"]
        if not isinstance(patterns_in, (list, tuple)) or not isinstance(replacement, str):
            raise ValueError("substitution 'patterns' is a list of strings and 'replacement' a string")
        patterns: list[str] = []
        for pattern in patterns_in:
            if not isinstance(pattern, str) or not pattern.strip():
                raise ValueError("substitution patterns must be non-empty strings")
            pattern = pattern.strip()
            if len(pattern) > MAX_SUBSTITUTION_PATTERN_CHARS:
                raise ValueError(
                    f"a substitution pattern is at most {MAX_SUBSTITUTION_PATTERN_CHARS} characters"
                )
            if seen.get(pattern.lower(), replacement) != replacement:
                raise ValueError(
                    f"pattern {pattern!r} appears in two rules with different replacements"
                )
            seen[pattern.lower()] = replacement
            patterns.append(pattern)
        if not patterns:
            raise ValueError("each substitution needs at least one pattern")
        out.append({"patterns": patterns, "replacement": replacement})
    return out
