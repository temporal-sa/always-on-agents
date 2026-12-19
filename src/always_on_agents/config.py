"""Runtime settings shared by the worker, CLI, web server, and tests.

Everything is read from environment variables so the same code runs against a
local dev server or Temporal Cloud (connection settings come from Temporal's
standard env/TOML profile loader, see ``worker.connect``). Each application
entry point first loads a ``.env`` file from the current directory if present.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import urlsplit


def load_dotenv(path: Path | str = ".env") -> None:
    """Load KEY=VALUE lines into the environment.

    Variables already set in the environment win. Blank values are skipped:
    an empty ``ANTHROPIC_API_KEY=`` would otherwise shadow an ``ant auth login``
    profile, which the Anthropic SDK only consults when no key is set.
    """
    path = Path(path)
    if not path.is_file():
        return
    for raw in path.read_text().splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.removeprefix("export ").split("=", 1)
        key, value = key.strip(), value.strip().strip("'\"")
        if key and value and key not in os.environ:
            os.environ[key] = value


PROVIDERS = ("anthropic", "bedrock", "openai", "ollama")
PURPOSES = ("personal", "research", "session", "briefing", "memory", "portfolio")


@dataclass(frozen=True)
class ModelTarget:
    provider: str
    model: str

    def __post_init__(self) -> None:
        if self.provider not in PROVIDERS:
            raise ValueError(f"Unknown model provider. Choose one of {', '.join(PROVIDERS)}.")
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._:/@+-]{0,255}", self.model) or "://" in self.model:
            raise ValueError("Expected a model ID, without a URL or whitespace.")
        if self.provider == "ollama" and self.model.lower().endswith(("-cloud", ":cloud")):
            raise ValueError("Choose a locally installed Ollama model.")

    def __str__(self) -> str:
        return f"{self.provider}/{self.model}"


@dataclass(frozen=True)
class ModelRoute:
    primary: ModelTarget
    fallback: ModelTarget | None = None

    def __post_init__(self) -> None:
        if self.fallback == self.primary:
            raise ValueError("The backup must be different from the primary model.")

    @classmethod
    def parse(cls, value: str) -> ModelRoute:
        parts = value.split(",")
        if len(parts) > 2:
            raise ValueError("Each route allows one primary and at most one backup.")
        targets = []
        for part in parts:
            provider, separator, model = part.strip().partition("/")
            if not separator or not model:
                raise ValueError("Expected provider/model or provider/model,provider/model.")
            targets.append(ModelTarget(provider.lower(), model))
        return cls(*targets)


def _route_overrides() -> dict[str, ModelRoute]:
    routes = {}
    for name, value in os.environ.items():
        if name.startswith("AGENT_ROUTE_"):
            purpose = name.removeprefix("AGENT_ROUTE_").lower()
            try:
                routes[purpose] = ModelRoute.parse(value)
            except ValueError as err:
                raise ValueError(f"{name}: {err}") from err
    return routes


@dataclass(frozen=True)
class Settings:
    # The sample routes interactive, scheduled, and background work separately
    # while polling all three queues from one process.
    interactive_queue: str = "agent-interactive"
    scheduled_queue: str = "agent-scheduled"
    background_queue: str = "agent-background"

    # Long-lived controller for the hot pool of sandbox VMs.
    pool_workflow_id: str = "workspace-pool"

    # Where the "application database" (SQLite) and fake VM/snapshot files live.
    data_dir: Path = field(default_factory=lambda: Path(".data"))

    # Runtime key detection lives in from_env. Keep credentials out of Settings.
    model_provider: str = "anthropic"
    claude_model: str = "claude-opus-5-5"
    bedrock_model: str = "anthropic.claude-opus-5-5"
    openai_model: str = "gpt-6.2-sol"
    ollama_model: str = "gemma4:e2b"
    ollama_url: str = "http://127.0.0.1:11434"
    routes: dict[str, ModelRoute] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.model_provider not in PROVIDERS:
            raise ValueError(f"AGENT_MODEL_PROVIDER must be one of {', '.join(PROVIDERS)}, not {self.model_provider!r}")

        if set(self.routes) - set(PURPOSES):
            raise ValueError(f"Unknown model route. Supported purposes: {', '.join(PURPOSES)}.")
        ModelTarget(self.model_provider, self.model_id)
        if not re.fullmatch(r"http://(?:127\.0\.0\.1|localhost|\[::1\])(?::[0-9]{1,5})?", self.ollama_url):
            raise ValueError("AGENT_OLLAMA_URL must be a loopback HTTP origin such as http://127.0.0.1:11434")
        if urlsplit(self.ollama_url).port == 0:
            raise ValueError("Invalid Ollama port.")

    @property
    def model_id(self) -> str:
        """The default model, before any per-purpose override."""
        return {
            "anthropic": self.claude_model,
            "bedrock": self.bedrock_model,
            "openai": self.openai_model,
            "ollama": self.ollama_model,
        }[self.model_provider]

    @property
    def model_routes(self) -> dict[str, ModelRoute]:
        default = ModelRoute(ModelTarget(self.model_provider, self.model_id))
        return {purpose: self.routes.get(purpose, default) for purpose in PURPOSES}

    @property
    def model_targets(self) -> tuple[ModelTarget, ...]:
        targets = (t for route in self.model_routes.values() for t in (route.primary, route.fallback) if t)
        return tuple(dict.fromkeys(targets))

    @property
    def db_path(self) -> Path:
        return self.data_dir / "agent.db"

    @property
    def all_queues(self) -> tuple[str, str, str]:
        return (self.interactive_queue, self.scheduled_queue, self.background_queue)

    @classmethod
    def from_env(cls) -> Settings:
        provider = os.environ.get("AGENT_MODEL_PROVIDER", "").strip().lower()
        routes = _route_overrides()
        claude = os.environ.get("AGENT_CLAUDE_MODEL", cls.claude_model)
        openai = os.environ.get("AGENT_OPENAI_MODEL", cls.openai_model)

        # Never add a provider to an explicitly configured deployment. Without
        # keys, keep the Claude SDK's existing local sign-in path.
        if not provider and not routes and os.environ.get("OPENAI_API_KEY", "").strip():
            if os.environ.get("ANTHROPIC_API_KEY", "").strip():
                route = ModelRoute(ModelTarget("anthropic", claude), ModelTarget("openai", openai))
                routes = dict.fromkeys(PURPOSES, route)
            else:
                provider = "openai"

        return cls(
            interactive_queue=os.environ.get("AGENT_INTERACTIVE_QUEUE", cls.interactive_queue),
            scheduled_queue=os.environ.get("AGENT_SCHEDULED_QUEUE", cls.scheduled_queue),
            background_queue=os.environ.get("AGENT_BACKGROUND_QUEUE", cls.background_queue),
            pool_workflow_id=os.environ.get("AGENT_POOL_WORKFLOW_ID", cls.pool_workflow_id),
            data_dir=Path(os.environ.get("AGENT_DATA_DIR", ".data")),
            model_provider=provider or cls.model_provider,
            claude_model=claude,
            bedrock_model=os.environ.get("AGENT_BEDROCK_MODEL", cls.bedrock_model),
            openai_model=openai,
            ollama_model=os.environ.get("AGENT_OLLAMA_MODEL", cls.ollama_model),
            ollama_url=os.environ.get("AGENT_OLLAMA_URL", cls.ollama_url).rstrip("/"),
            routes=routes,
        )
