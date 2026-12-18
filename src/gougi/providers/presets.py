# SPDX-License-Identifier: Apache-2.0
"""One-line provider presets for common OpenAI-compatible endpoints.

Keys are read from environment variables by name; nothing secret is
stored in code or config files.
"""
from __future__ import annotations

from .openai_compat import OpenAICompatProvider


def openai(model="gpt-4o-mini", *, api_key_env="OPENAI_API_KEY"):
    return OpenAICompatProvider(
        "openai", "https://api.openai.com/v1", model,
        api_key_env=api_key_env)


def openrouter(model, *, api_key_env="OPENROUTER_API_KEY"):
    return OpenAICompatProvider(
        "openrouter", "https://openrouter.ai/api/v1", model,
        api_key_env=api_key_env)


def ollama(model="llama3.1", *, base_url="http://localhost:11434/v1"):
    """Local Ollama; no API key needed."""
    return OpenAICompatProvider("ollama", base_url, model)


def lmstudio(model="local-model", *, base_url="http://localhost:1234/v1"):
    """Local LM Studio; no API key needed."""
    return OpenAICompatProvider("lmstudio", base_url, model)


def custom(name, base_url, model, *, api_key_env=None):
    return OpenAICompatProvider(name, base_url, model,
                                api_key_env=api_key_env)


PRESETS = {
    "openai": openai,
    "openrouter": openrouter,
    "ollama": ollama,
    "lmstudio": lmstudio,
}
