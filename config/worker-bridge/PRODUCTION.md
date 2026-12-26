# Production Worker identity

The Worker provides the canonical ULID, authenticated owner, commit, origin,
Plan slug and sealed catalogue Plan ID. The ingress authenticates the pinned
Worker route. The finite worker validates the sealed Markdown payload and
materializes the pinned Plan ID from the production Control database.

The job ledger, handoff and return frames retain the ULID. The existing
document execution engine still uses its own UUIDs for internal child operations.
The maintenance function checks the system production job unit before making an
explicit interrupted-job disposition. Launch uses the existing protected socket.
