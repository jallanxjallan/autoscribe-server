"""Opaque identities for new submission operations."""

def new_submission_id() -> str:
    """Allocate once for a new operation; transports must retain it for retries."""
    import uuid
    return str(uuid.uuid4())


def validate_submission_id(value: object) -> str:
    """Require canonical lowercase RFC 4122 UUIDv4, without semantic prefixes."""
    import uuid
    if not isinstance(value, str):
        raise ValueError('submission_id must be a canonical UUIDv4')
    try:
        parsed = uuid.UUID(value)
    except (ValueError, AttributeError) as exc:
        raise ValueError('submission_id must be a canonical UUIDv4') from exc
    if parsed.version != 4 or parsed.variant != uuid.RFC_4122 or str(parsed) != value:
        raise ValueError('submission_id must be a canonical UUIDv4')
    return value


def call_identity(submission: str) -> str:
    """The native ASC identity encoding for a validated submission."""
    import hashlib
    return 'call_' + hashlib.sha1(validate_submission_id(submission).encode()).hexdigest()


def validate_worker_job_id(value: object) -> str:
    """Validate the canonical Worker-generated ULID, separate from child UUIDs."""
    import re
    if not isinstance(value, str) or re.fullmatch(r'[0-7][0-9A-HJKMNP-TV-Z]{25}', value) is None:
        raise ValueError('job_id must be a canonical ULID')
    return value


def worker_call_identity(job: str) -> str:
    """Derive the internal Redis call key without replacing the transport ULID."""
    import hashlib
    return 'call_' + hashlib.sha1(validate_worker_job_id(job).encode()).hexdigest()
