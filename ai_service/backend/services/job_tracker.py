
from __future__ import annotations

import datetime
import hashlib
import json
import os
import re
import threading
import uuid
from collections.abc import MutableMapping, MutableSet
from typing import Any, Iterator

from backend.schemas.lessons import LessonRequest
from backend.services import job_store


job_lock = threading.Lock()
shutdown_failed_jobs: set[str] = set()
shutting_down: bool = False


def _utc_now() -> str:
    return datetime.datetime.now(datetime.timezone.utc).isoformat()


class _TrackedDict(dict):
    """Dictionary that persists nested changes to the complete job record."""

    def __init__(self, data: dict, callback):
        dict.__init__(self, data)
        self._callback = callback

    def _wrap(self, value):
        if isinstance(value, dict) and not isinstance(value, _TrackedDict):
            return _TrackedDict(value, self._callback)
        return value

    def __getitem__(self, key):
        value = dict.__getitem__(self, key)
        wrapped = self._wrap(value)
        if wrapped is not value:
            dict.__setitem__(self, key, wrapped)
        return wrapped

    def __setitem__(self, key, value):
        dict.__setitem__(self, key, value)
        self._callback()

    def __delitem__(self, key):
        dict.__delitem__(self, key)
        self._callback()

    def update(self, *args, **kwargs):
        dict.update(self, *args, **kwargs)
        self._callback()

    def setdefault(self, key, default=None):
        if key not in self:
            self[key] = default
        return self[key]

    def pop(self, key, *args):
        value = dict.pop(self, key, *args)
        self._callback()
        return value

    def clear(self):
        dict.clear(self)
        self._callback()

class _JobStatusStore(MutableMapping):
    """SQLite-backed mapping compatible with the existing job_status API."""

    def __getitem__(self, job_id: str):
        payload = job_store.get_job(job_id)
        if payload is None:
            raise KeyError(job_id)

        root = None

        def persist():
            job_store.save_job(job_id, dict(root))

        root = _TrackedDict(payload, persist)
        return root

    def __setitem__(self, job_id: str, payload: dict):
        job_store.save_job(job_id, dict(payload))

    def __delitem__(self, job_id: str):
        if job_store.get_job(job_id) is None:
            raise KeyError(job_id)
        job_store.delete_job(job_id)

    def __iter__(self) -> Iterator[str]:
        return iter(job_store.get_all_jobs())

    def __len__(self) -> int:
        return len(job_store.get_all_jobs())

    def clear(self):
        job_store.clear_jobs()


class _GenerationCache(MutableMapping):
    """SQLite-backed generation cache."""

    def __getitem__(self, key: str) -> str:
        entries = job_store.get_cache_entries()
        if key not in entries:
            raise KeyError(key)
        return entries[key]

    def __setitem__(self, key: str, job_id: str):
        job_store.set_cache_entry(key, job_id)

    def __delitem__(self, key: str):
        if key not in job_store.get_cache_entries():
            raise KeyError(key)
        job_store.delete_cache_entry(key)

    def __iter__(self) -> Iterator[str]:
        return iter(job_store.get_cache_entries())

    def __len__(self) -> int:
        return len(job_store.get_cache_entries())

    def clear(self):
        job_store.clear_cache()


class _ActiveJobs(MutableSet):
    """Active jobs are derived from persisted queued/processing statuses."""

    def __contains__(self, job_id):
        return job_id in job_store.get_active_jobs()

    def __iter__(self):
        return iter(job_store.get_active_jobs())

    def __len__(self):
        return len(job_store.get_active_jobs())

    def add(self, job_id):
        if job_store.get_job(job_id) is None:
            job_store.save_job(
                job_id,
                {"status": "queued", "meta": {"timestamps": {"queued_at": _utc_now()}}},
            )

    def discard(self, job_id):
        payload = job_store.get_job(job_id)
        if payload and payload.get("status") in ("queued", "processing"):
            payload["status"] = "failed"
            payload["failure_code"] = "job_cancelled"
            payload["error"] = "Job was stopped before completion."
            payload["failed_at"] = _utc_now()
            job_store.save_job(job_id, payload)

    def clear(self):
        for job_id in list(self):
            self.discard(job_id)


active_jobs = _ActiveJobs()
job_status = _JobStatusStore()
generation_cache = _GenerationCache()


def compute_cache_key(data: LessonRequest) -> str:
    """Compute a canonical SHA-256 hash for identical lesson parameters."""
    cache_data = json.dumps(
        {
            "course": data.course,
            "topic": data.topic,
            "celebrity": data.celebrity,
            "language": data.language,
            "voice_id": data.voice_id,
            "gender": data.gender,
            "speech_rate": data.speech_rate,
            "speech_pitch": data.speech_pitch,
            "preferences": (
                data.preferences.model_dump(exclude_none=True)
                if data.preferences else None
            ),
        },
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    return hashlib.sha256(cache_data.encode("utf-8")).hexdigest()


def compute_base_filename(topic: str, force: bool = False) -> str:
    """Generate a clean, timestamped base filename for artifacts."""
    topic_clean = re.sub(r"[^\w\s-]", "", topic).strip().replace(" ", "_")
    topic_clean = topic_clean[:81]
    timestamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S_%f")
    unique_suffix = uuid.uuid4().hex[:8]
    return f"{topic_clean}_{timestamp}_{unique_suffix}"


def remove_failed_generation_cache(base_filename: str) -> None:
    """Remove cache entries that still point to this failed job."""
    for key, cached_filename in list(generation_cache.items()):
        if cached_filename == base_filename:
            generation_cache.pop(key, None)


def queue_job(
    base_filename: str,
    cache_key: str | None = None,
    force: bool = False,
) -> None:
    """Register a new job in persistent storage."""
    initial_status = {
        "status": "queued",
        "meta": {"timestamps": {"queued_at": _utc_now()}},
    }

    if cache_key and not force:
        job_store.set_cache_entry(cache_key, base_filename)

    job_status[base_filename] = initial_status


def try_queue_job(
    base_filename: str,
    cache_key: str | None = None,
    force: bool = False,
    max_active_jobs: int = 2,
) -> bool:
    """Atomically reserve a job when capacity is available."""
    initial_status = {
        "status": "queued",
        "meta": {"timestamps": {"queued_at": _utc_now()}},
    }

    result = job_store.reserve_job(
        job_id=base_filename,
        initial_status=initial_status,
        cache_key=cache_key,
        force=force,
        max_active_jobs=max_active_jobs,
    )
    return result["result"] == "queued"


def init_job_processing(base_filename: str) -> None:
    """Update job status to processing with a timestamp."""
    if base_filename not in job_status:
        job_status[base_filename] = {
            "status": "processing",
            "meta": {"timestamps": {"started_at": _utc_now()}},
        }
        return

    status = job_status[base_filename]
    status["status"] = "processing"
    meta = status.setdefault("meta", {})
    timestamps = meta.setdefault("timestamps", {})
    timestamps["started_at"] = _utc_now()


def mark_job_failed(
    base_filename: str,
    error: Exception | str | None = None,
    *,
    failure_code: str = "generation_failed",
) -> None:
    """Record a safe public failure state and clear the generation cache."""
    public_messages = {
        "narration_failed": "Narration generation failed.",
        "source_video_missing": "Video rendering failed.",
        "ffmpeg_failed": "Video rendering failed.",
        "output_missing": "Video rendering failed.",
        "provider_failed": "AI provider generation failed.",
        "generation_failed": "Lesson generation failed.",
        "worker_restarted": "Job interrupted because the worker restarted.",
    }

    if failure_code not in public_messages:
        failure_code = "generation_failed"

    try:
        status = job_status.setdefault(base_filename, {})
        if base_filename not in shutdown_failed_jobs:
            message = public_messages[failure_code]
            status["status"] = "failed"
            status["error"] = message
            status["reason"] = message
            status["failure_code"] = failure_code

        meta = status.setdefault("meta", {})
        timestamps = meta.setdefault("timestamps", {})
        timestamps.setdefault("failed_at", _utc_now())

    finally:
        remove_failed_generation_cache(base_filename)


def mark_job_ready(
    base_filename: str,
    cloudinary_url: str | None,
    local_video_url: str,
    subtitle_vtt_url: str | None,
    subtitle_srt_url: str | None,
    meta_info: dict[str, Any],
) -> None:
    """Mark a job ready and persist delivery URLs and metadata."""
    if base_filename in shutdown_failed_jobs:
        return

    if base_filename not in job_status:
        return

    status = job_status[base_filename]
    status["status"] = "ready"
    status["cloudinary_url"] = cloudinary_url
    status["local_video_url"] = local_video_url
    status["subtitle_url"] = subtitle_vtt_url
    status["subtitle_vtt_url"] = subtitle_vtt_url
    status["subtitle_srt_url"] = subtitle_srt_url

    meta = status.setdefault("meta", {})
    timestamps = meta.setdefault("timestamps", {})

    for key, value in meta_info.items():
        meta[key] = value

    timestamps["completed_at"] = _utc_now()


def get_job_status(job_id: str) -> dict[str, Any]:
    """Retrieve current job status."""
    status_data = job_status.get(job_id, {"status": "not_found"})
    if isinstance(status_data, str):
        return {"status": status_data}
    return status_data


def get_transcript_content(base_dir: str, filename: str) -> dict[str, str]:
    """Read saved transcript content safely."""
    file_path = os.path.join(base_dir, "outputs", "text", filename)
    if os.path.exists(file_path):
        with open(file_path, "r", encoding="utf-8") as file:
            return {"content": file.read()}
    return {"error": "Transcript not found"}
