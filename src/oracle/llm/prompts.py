from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path

from oracle.core.hashing import sha256_text
from oracle.core.types import OracleModel


class PromptTemplate(OracleModel):
    name: str
    version: str
    body: str

    def render(self, context: Mapping[str, str]) -> RenderedPrompt:
        try:
            body = self.body.format(**context)
        except KeyError as exc:
            missing = str(exc).strip("'")
            raise PromptRenderError(f"missing prompt context key: {missing}") from exc
        return RenderedPrompt(
            name=self.name,
            version=self.version,
            messages=(body,),
            input_hash=sha256_text(body),
        )


class RenderedPrompt(OracleModel):
    name: str
    version: str
    messages: tuple[str, ...]
    input_hash: str


class PromptRenderError(ValueError):
    pass


class PromptRegistry:
    def __init__(self, templates: tuple[PromptTemplate, ...]) -> None:
        names = [template.name for template in templates]
        duplicates = sorted({name for name in names if names.count(name) > 1})
        if duplicates:
            raise PromptRenderError(
                f"duplicate prompt template: {', '.join(duplicates)}"
            )
        self._templates = {template.name: template for template in templates}

    @property
    def names(self) -> tuple[str, ...]:
        return tuple(sorted(self._templates))

    @classmethod
    def from_dir(cls, root: Path) -> PromptRegistry:
        templates = tuple(parse_prompt_file(path) for path in sorted(root.glob("*.md")))
        return cls(templates)

    def get(self, name: str) -> PromptTemplate:
        try:
            return self._templates[name]
        except KeyError as exc:
            raise KeyError(f"unknown prompt template: {name}") from exc


def parse_prompt_file(path: Path) -> PromptTemplate:
    return parse_prompt_text(path.read_text(encoding="utf-8"), source=path)


def parse_prompt_text(text: str, *, source: Path) -> PromptTemplate:
    metadata, body = _split_frontmatter(text, source)
    return PromptTemplate(
        name=_required_metadata(metadata, "name", source),
        version=_required_metadata(metadata, "version", source),
        body=body.strip(),
    )


def _split_frontmatter(text: str, path: Path) -> tuple[dict[str, str], str]:
    lines = text.splitlines()
    if not lines or lines[0].strip() != "---":
        raise PromptRenderError(f"prompt file missing frontmatter: {path}")
    try:
        end_index = next(index for index, line in enumerate(lines[1:], start=1) if line == "---")
    except StopIteration as exc:
        raise PromptRenderError(f"prompt file frontmatter is not closed: {path}") from exc
    metadata: dict[str, str] = {}
    for line in lines[1:end_index]:
        key, separator, value = line.partition(":")
        if not separator:
            raise PromptRenderError(f"invalid prompt metadata line in {path}: {line}")
        metadata[key.strip()] = value.strip()
    body = "\n".join(lines[end_index + 1 :])
    return metadata, body


def _required_metadata(metadata: dict[str, str], key: str, path: Path) -> str:
    value = metadata.get(key)
    if not value:
        raise PromptRenderError(f"prompt file missing metadata `{key}`: {path}")
    return value
