"""Typed execution snapshot and component data."""
from __future__ import annotations

import hashlib
import json
import re
from typing import Literal, Self

from pydantic import BaseModel, ConfigDict, Field, JsonValue, model_validator


class InvalidRecord(ValueError):
    pass


def digest(text: str) -> str:
    return hashlib.sha256(text.encode('utf-8')).hexdigest()



class Model(BaseModel):
    model_config = ConfigDict(extra='forbid', frozen=True, populate_by_name=True, allow_inf_nan=False)


def markdown_body(text: str) -> str:
    """Remove only the leading metadata span; preserve every body byte."""
    match=re.match(r'\A(?:\ufeff)?---\r?\n.*?^---(?:\r?\n|$)',text,re.M|re.S)
    if match:return text[match.end():]
    if re.match(r'\A(?:\ufeff)?---\r?\n',text):
        raise ValueError('Unclosed frontmatter')
    return text


class Instruction(Model):
    component: str
    position: int = Field(ge=1)
    id: str
    label: str
    kind: str
    body: str
    source_commit: str
    content_sha256: str


class Step(Model):
    position: int = Field(ge=1)
    id: str = Field(min_length=1)
    label: str
    engine_kind: Literal['llm','script','rag']
    engine: str = Field(min_length=1)
    model: str | None = None
    script: str | None = None
    rag_profile: str | None = None
    args: dict[str, JsonValue] = Field(default_factory=dict)
    instructions: tuple[Instruction, ...] = ()
    source_commit: str
    content_sha256: str

    @model_validator(mode='after')
    def entrypoint(self) -> Self:
        if not {'llm':self.model,'script':self.script,'rag':self.rag_profile}[self.engine_kind]:
            raise ValueError('Step has no component entrypoint')
        return self

    @property
    def component(self) -> str:
        return {'llm':self.model,'script':self.script,'rag':self.rag_profile}[self.engine_kind]


PLAN_PATTERN = r'^[a-z][a-z0-9]*(?:-[a-z0-9]+)*$'


class Plan(Model):
    id: str = Field(pattern=PLAN_PATTERN)
    label: str
    description: str
    scope: str | None = None
    revision: str
    steps: tuple[Step, ...]

    @model_validator(mode='after')
    def unique_steps(self) -> Self:
        if not self.steps or len({s.position for s in self.steps})!=len(self.steps) or len({s.id for s in self.steps})!=len(self.steps):
            raise ValueError('Plan must have nonempty unique step identities and positions')
        return self

    @property
    def snapshot_sha256(self) -> str:
        return digest(json.dumps(self.model_dump(mode='json'),sort_keys=True,separators=(',',':')))

    @property
    def ordered_steps(self) -> tuple[Step, ...]:
        return tuple(sorted(self.steps,key=lambda s:s.position))


class RetrievalConfiguration(Model):
    service: str
    service_sha256: str = Field(pattern=r'^[0-9a-f]{64}$')
    candidate_id: str = Field(pattern=r'^candidate_[0-9a-f]{32}$')
    mode: Literal['semantic', 'tagged']
    top: int = Field(default=5, ge=1, le=100, strict=True)
    tags: tuple[str, ...] = ()

    @model_validator(mode='after')
    def selection(self) -> Self:
        from pathlib import Path
        if not Path(self.service).is_absolute() or Path(self.service).name != 'train-candidate.py':
            raise ValueError('Expected absolute Model Management train-candidate.py interface')
        if any(not tag.strip() for tag in self.tags) or len(set(self.tags)) != len(self.tags):
            raise ValueError('Invalid tag filters')
        if (self.mode == 'tagged') != bool(self.tags):
            raise ValueError('Tagged mode requires tags; semantic mode does not accept tags')
        return self


class RetrievedPassage(Model):
    chunk_id: str = Field(pattern=r'^[0-9a-f]{64}$')
    passage: str = Field(min_length=1)
    slug: str = Field(min_length=1)
    receipt: str = Field(pattern=r'^[0-9a-f]{64}$')
    uri: str = Field(min_length=1)
    tags: tuple[str, ...]
    ordinal: int = Field(ge=0)
    start: int = Field(ge=0)
    end: int = Field(gt=0)
    content_sha256: str = Field(pattern=r'^[0-9a-f]{64}$')
    rank: int = Field(ge=1)
    score: float = Field(ge=-1.0000001, le=1.0000001)

    @model_validator(mode='after')
    def integrity(self) -> Self:
        if digest(self.passage) != self.content_sha256 or self.end-self.start != len(self.passage):
            raise ValueError('Retrieved passage checksum or range mismatch')
        return self


class RetrievalResult(Model):
    schema_version: Literal['asc.retrieval.v1'] = 'asc.retrieval.v1'
    selection: RetrievalConfiguration
    query: str = Field(min_length=1)
    results: tuple[RetrievedPassage, ...]

    @model_validator(mode='after')
    def integrity(self) -> Self:
        if len(self.results)>self.selection.top or len({r.chunk_id for r in self.results})!=len(self.results):
            raise ValueError('Duplicate or excessive retrieved passages')
        if [r.rank for r in self.results]!=list(range(1,len(self.results)+1)):
            raise ValueError('Invalid retrieval ranks')
        if any(not set(self.selection.tags).issubset(r.tags) for r in self.results):
            raise ValueError('Retrieval response violates selected tag filters')
        if any(a.score<b.score for a,b in zip(self.results,self.results[1:])):
            raise ValueError('Retrieval response is not score ordered')
        return self


class ProviderResponse(Model):
    provider: str
    model: str
    status: str
    response_id: str | None
    request_id: str | None
    usage: dict[str, JsonValue] | None


