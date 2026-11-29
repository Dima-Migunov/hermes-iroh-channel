# Attachment Review Fixes Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Fix the verified transport and Hermes-gateway blockers from the attachment review without changing the wire protocol, legacy text behavior, or release version.

**Architecture:** Attachment streams become strict about newline framing and clean EOF before a session starts. The gateway uses Hermes's real event types and document cache helper, and treats the whole external staging call as one rejection boundary.

**Tech Stack:** Python 3.14, asyncio, pytest, Hermes gateway APIs represented by contract-shaped fakes, Iroh transport without a local SDK.

**Spec:** `openspec/changes/add-attachment-support/design.md`, `openspec/changes/add-attachment-support/specs/channel-protocol/spec.md`, and `openspec/changes/add-attachment-support/specs/gateway-integration/spec.md`.

## Global Constraints

- Keep ALPN exactly `iroh-channel/1` and legacy text prompt bytes unchanged.
- Keep `transport.py` free of Hermes imports and types.
- Keep JSON lines at or below 65,536 bytes, attachment count at 1–10, per-file size at or below 10 MiB, and total size at or below 25 MiB.
- Keep the 30-second initial prompt timeout, 30-second inter-chunk idle timeout, and 120-second total upload deadline.
- Keep `invalid_attachment`, `attachment_too_large`, and `attachment_rejected` as additive stable errors.
- No file bytes or secrets may be logged or returned in protocol errors.
- No `git add`, commit, PR creation, or release publication is authorized.
- Findings 6 and 8 (release automation and release-note baseline) are explicitly out of scope. Do not invent an attachment-capable version; tasks 5.3 and 5.5 remain unchecked.

## Review Focus

- A valid final chunk followed by another frame or unterminated bytes must fail before `start`, not be silently ignored.
- A handler that cannot accept the third argument must reject an attachment prompt before `start`, never discard files and report success.
- A real Hermes `MessageEvent` requires the `MessageType.TEXT` enum member and a list for `media_text_inlined`.
- Audio, video, SVG, and other non-PNG/JPEG/GIF/WebP files must use document caching even when MIME or extension would trigger specialized Hermes routing.
- Any unexpected external cache exception must become `attachment_rejected` without logging its message or file contents.

---

### Task 1: Require complete attachment framing and release duplicate buffers

**Files:**
- Modify: `transport.py:998-1114`
- Modify: `tests/test_attachment_upload.py`
- Modify: `tests/test_server_guards.py`
- Modify: `tests/test_gateway_adapter.py:2688-2691`

**Interfaces:**
- Consumes: `LineReader`, `read_attachment_line`, `assemble_attachments`, `Attachment`, `AttachmentData`.
- Produces: `LineReader.read_line(*, limit=MAX_PROMPT_BYTES, timeout=PROMPT_TIMEOUT, empty_error=ERR_INVALID_PROMPT, require_newline: bool = False) -> bytes`, `LineReader.ensure_eof(*, timeout: float) -> None`, and `finish_attachment_upload(reader, deadline, *, idle_timeout=ATTACHMENT_IDLE_TIMEOUT) -> None`.

- [ ] **Step 1: Write failing framing tests**

Add to `tests/test_attachment_upload.py`:

```python
async def test_assembly_rejects_an_unterminated_final_chunk():
    raw = chunk("a", encoded(b"a"))[:-1]

    with pytest.raises(transport.PromptError) as excinfo:
        await assemble((metadata("a", 1),), [raw])

    assert excinfo.value.code == "invalid_attachment"


async def test_assembly_times_out_waiting_for_eof_after_the_complete_set():
    class StalledRecv:
        def __init__(self, first):
            self.first = first

        async def read(self, size_limit):
            if self.first is not None:
                chunk = self.first
                self.first = None
                return chunk
            await asyncio.Future()

    reader = transport.LineReader(StalledRecv(chunk("a", encoded(b"a"))))

    with pytest.raises(transport.PromptError) as excinfo:
        await transport.assemble_attachments(
            reader,
            (metadata("a", 1),),
            asyncio.get_running_loop().time() + 0.01,
        )

    assert excinfo.value.code == "timeout"


async def test_finish_upload_rejects_an_expired_deadline_before_reading():
    recv = FakeRecv([])
    reader = transport.LineReader(recv)
    finish_attachment_upload = getattr(transport, "finish_attachment_upload", None)
    assert finish_attachment_upload is not None

    with pytest.raises(transport.PromptError) as excinfo:
        await finish_attachment_upload(
            reader, asyncio.get_running_loop().time() - 1
        )

    assert excinfo.value.code == "timeout"
    assert recv.reads == 0


@pytest.mark.parametrize(
    "trailing",
    [b'{"type":"done"}\n', b"trailing without newline"],
)
async def test_assembly_rejects_trailing_data_after_the_complete_set(trailing):
    with pytest.raises(transport.PromptError) as excinfo:
        await assemble(
            (metadata("a", 1),),
            [chunk("a", encoded(b"a")), trailing],
        )

    assert excinfo.value.code == "invalid_attachment"
```

Add to `tests/test_server_guards.py`:

```python
async def test_trailing_attachment_frame_is_rejected_before_session_start(tmp_path):
    server = make_server(tmp_path)
    invoked = []

    async def handler(session, text, attachments):
        invoked.append((text, attachments))
        await session.finish()

    server.set_prompt_handler(handler)
    payload = (
        attachment_prompt_bytes()
        + attachment_chunk_bytes()
        + b'{"type":"done"}\n'
    )
    bi = FakeBi(payload)
    bi._recv = EofRecv(payload)

    await server._serve_stream(bi, NODE_A)

    assert bi.frames() == [
        {"type": "error", "message": transport.ERR_INVALID_ATTACHMENT}
    ]
    assert invoked == []
    assert server._sessions == {}
    assert server._upload_reservations == set()
```

- [ ] **Step 2: Run the new tests and verify RED**

Run:

```bash
/tmp/opencode/hermes-iroh-channel-test-venv/bin/python3 -m pytest -q tests/test_attachment_upload.py tests/test_server_guards.py -k 'unterminated_final or trailing_data_after or trailing_attachment_frame or times_out_waiting_for_eof or expired_deadline'
```

Expected: the new tests fail because the final chunk is accepted without a newline, assembly returns before checking trailing data, and clean-EOF deadline handling is missing.

- [ ] **Step 3: Implement strict attachment completion**

In `LineReader.read_line`, add `require_newline: bool = False`. On EOF with a nonempty buffer, raise `PromptError(empty_error, "stream ended before a line terminator")` when `require_newline` is true; otherwise preserve the current legacy return behavior.

Pass `require_newline=True` from `read_attachment_line`.

Add `LineReader.ensure_eof(*, timeout: float)` using the same bounded-wait pattern as `read_line`: an empty buffer plus EOF succeeds; any buffered or newly received byte raises `PromptError(ERR_INVALID_ATTACHMENT, "data follows the completed attachment set")`; timeout remains `timeout`.

Add:

```python
async def finish_attachment_upload(
    reader: LineReader,
    deadline: float,
    *,
    idle_timeout: float = ATTACHMENT_IDLE_TIMEOUT,
) -> None:
    remaining = deadline - asyncio.get_running_loop().time()
    if remaining <= 0:
        raise PromptError(ERR_TIMEOUT, "attachment upload deadline exceeded")
    await reader.ensure_eof(timeout=min(idle_timeout, remaining))
```

After the assembly loop completes, await `finish_attachment_upload(reader, deadline)` before copying bytes. Build results with `bytes(buffers.pop(item.id))` so the bytearray is released during conversion.

- [ ] **Step 4: Make test streams model the documented half-close**

In `FakeBi.__init__`, use `EofRecv(payload)` when a payload was supplied and `FakeRecv(None)` when no payload was supplied. This preserves open-stream timeout tests while making completed uploads reach clean EOF. `GatedRecv` already returns EOF after its released chunk. In the gateway staging-failure test, change its local `FakeRecv` to return `payload` once and `b""` thereafter.

- [ ] **Step 5: Run transport tests and verify GREEN**

Run:

```bash
/tmp/opencode/hermes-iroh-channel-test-venv/bin/python3 -m pytest -q tests/test_attachment_upload.py tests/test_prompt_read.py tests/test_server_guards.py tests/test_frames.py
```

Expected: all pass, including `test_legacy_text_prompt_ignores_trailing_bytes`.

---

### Task 2: Reject handlers that cannot receive attachments

**Files:**
- Modify: `transport.py:1848-1882`, `transport.py:1953-1971`
- Modify: `tests/test_server_guards.py`

**Interfaces:**
- Consumes: `PromptHandler`, `AttachmentData`, `ERR_ATTACHMENT_REJECTED`.
- Produces: two-argument fallback only when `attachments == ()`; attachment prompts require a handler bindable as `(session, text, attachments)` before `StreamSession` creation.

- [ ] **Step 1: Replace the lossy compatibility test with a rejection test**

Replace `test_attachment_prompt_preserves_a_two_argument_handler` with:

```python
@pytest.mark.parametrize("handler_kind", ["two_arg", "keyword_only", "missing"])
async def test_attachment_prompt_rejects_handler_without_third_positional_argument(
    tmp_path, handler_kind
):
    server = make_server(tmp_path)
    invoked = []

    if handler_kind == "keyword_only":
        async def handler(session, text, *, attachments=()):
            invoked.append((text, attachments))
            await session.finish()
    elif handler_kind == "two_arg":
        async def handler(session, text):
            invoked.append(text)
            await session.finish()

    if handler_kind != "missing":
        server.set_prompt_handler(handler)
    bi = FakeBi(attachment_prompt_bytes() + attachment_chunk_bytes())

    await server._serve_stream(bi, NODE_A)

    assert bi.frames() == [
        {"type": "error", "message": transport.ERR_ATTACHMENT_REJECTED}
    ]
    assert invoked == []
    assert server._sessions == {}
    assert server._upload_reservations == set()
```

Update successful attachment tests in the reservation/atomicity section to use `async def handler(session, text, attachments)` and append the text. Keep legacy text-only two-argument handlers unchanged.

- [ ] **Step 2: Run the rejection tests and verify RED**

Run:

```bash
/tmp/opencode/hermes-iroh-channel-test-venv/bin/python3 -m pytest -q tests/test_server_guards.py -k 'rejects_handler_without_third'
```

Expected: all three cases fail because the server emits `start` and then either invokes the handler without files or reports `internal_error`.

- [ ] **Step 3: Check handler compatibility before session creation**

After attachment assembly and reservation cleanup, set `handler = self.prompt_handler`. If attachments exist, reject a missing handler with `ERR_ATTACHMENT_REJECTED`; otherwise call `inspect.signature(handler).bind(None, "", ())` and reject `TypeError` or `ValueError` with the same error. Return before constructing `StreamSession`, and reuse this checked handler when creating the handler task instead of fetching it again after `start`.

In `_run_handler`, call three arguments directly when attachments are nonempty. Keep the existing bind-or-two-argument fallback only for text-only prompts.

- [ ] **Step 4: Run server tests and verify GREEN**

Run:

```bash
/tmp/opencode/hermes-iroh-channel-test-venv/bin/python3 -m pytest -q tests/test_server_guards.py tests/test_attachment_upload.py
```

Expected: all pass; no attachment upload can invoke a handler that would drop its files.

---

### Task 3: Match real Hermes event admission types

**Files:**
- Modify: `gateway_adapter.py:1932-1955`
- Modify: `tests/test_gateway_adapter.py:2555-2628`

**Interfaces:**
- Consumes: `event_factory`, `gateway.platforms.base.MessageType`.
- Produces: attachment events with `message_type=MessageType.TEXT` and `media_text_inlined=[]`; text-only events remain unchanged.

- [ ] **Step 1: Make the event tests assert the real Hermes shape**

Add `from enum import Enum` and a test-only enum:

```python
class FakeMessageType(Enum):
    TEXT = "TEXT"
```

In each attachment-event test's fake `gateway.platforms.base` module, set `base.MessageType = FakeMessageType`. Replace the two pairs of assertions with:

```python
assert event.message_type is FakeMessageType.TEXT
assert event.media_text_inlined == []
assert isinstance(event.media_text_inlined, list)
```

- [ ] **Step 2: Run the event tests and verify RED**

Run:

```bash
/tmp/opencode/hermes-iroh-channel-test-venv/bin/python3 -m pytest -q tests/test_gateway_adapter.py -k 'attachment_prompt_builds_one_event or attachment_only_prompt'
```

Expected: both fail because production still passes `"TEXT"` and `""`.

- [ ] **Step 3: Use the Hermes enum and list**

Inside the attachment branch of `_on_prompt`, import `MessageType` from `gateway.platforms.base`, then pass:

```python
message_type=MessageType.TEXT,
media_text_inlined=[],
```

Do not change the text-only `event_factory(text=text, source=source)` branch.

- [ ] **Step 4: Run gateway tests and verify GREEN**

Run:

```bash
/tmp/opencode/hermes-iroh-channel-test-venv/bin/python3 -m pytest -q tests/test_gateway_adapter.py
```

Expected: all gateway tests pass.

---

### Task 4: Force non-allowlisted files through document caching

**Files:**
- Modify: `gateway_adapter.py:1904-1926`, `gateway_adapter.py:1947-1955`
- Modify: `tests/test_gateway_adapter.py:2508-2594`
- Modify: `openspec/changes/add-attachment-support/design.md:110-120`
- Modify: `openspec/changes/add-attachment-support/tasks.md:23`

**Interfaces:**
- Consumes: `cache_media_bytes_async`, `cache_document_from_bytes_async`, `IMAGE_MIME_TYPES`.
- Produces: `_stage_attachments(...) -> tuple[str, ...]` containing ordered cache paths; images use media caching and every other MIME uses document caching.

- [ ] **Step 1: Rewrite the staging test to distinguish both Hermes helpers**

Use four image cases (`image/png`, `image/jpeg`, `image/gif`, `image/webp`) and four document cases (`application/pdf`, `audio/mpeg`, `video/mp4`, `image/svg+xml`). Give audio/video/SVG matching extensions.

The fake media helper records `("image", data, filename, mime_type, default_kind)` and returns `SimpleNamespace(path=...)`. The fake document helper records `("document", data, filename)` and returns a path string. Assert exact call order and that `_stage_attachments` returns only ordered path strings.

Add `cache_document_from_bytes_async` to the fake base module in the mixed PNG/PDF event test.

- [ ] **Step 2: Run the staging test and verify RED**

Run:

```bash
/tmp/opencode/hermes-iroh-channel-test-venv/bin/python3 -m pytest -q tests/test_gateway_adapter.py -k 'attachment_staging_is_sequential'
```

Expected: it fails because PDF/audio/video/SVG are sent through `cache_media_bytes_async`.

- [ ] **Step 3: Implement the document-specific path**

For MIME values in `IMAGE_MIME_TYPES`, call `cache_media_bytes_async` with `default_kind="image"`, reject `None`, and use `cached.path`. For every other MIME, call `cache_document_from_bytes_async(attachment.data, filename=metadata.name)` and use its returned path. Reject an empty path. Return the ordered path tuple and build `media_urls=list(staged)`.

- [ ] **Step 4: Update the active design and task to match the real API**

In design section 5, state that PNG/JPEG/GIF/WebP use Hermes media caching and all other files use the document-specific byte cache so MIME or extension cannot select audio/video/image handling. Keep sequential order and all-or-nothing submission unchanged.

Revise task 3.1 to name both helpers while preserving its checked status and acceptance criteria.

- [ ] **Step 5: Run gateway tests and spec validation**

Run:

```bash
/tmp/opencode/hermes-iroh-channel-test-venv/bin/python3 -m pytest -q tests/test_gateway_adapter.py
openspec validate --all
```

Expected: all gateway tests and all OpenSpec validations pass.

---

### Task 5: Sanitize and classify every staging refusal

**Files:**
- Modify: `gateway_adapter.py:1938-1946`
- Modify: `tests/test_gateway_adapter.py:2631-2705`

**Interfaces:**
- Consumes: `_stage_attachments`, `ERR_ATTACHMENT_REJECTED`.
- Produces: every ordinary exception from external staging maps to `attachment_rejected`; only the exception class name is logged.

- [ ] **Step 1: Add an unexpected cache failure containing a secret**

Add `RuntimeError("secret-file-contents")` to the existing staging-failure parameter matrix and add the `caplog` fixture. For that case, assert the exact start/error sequence, no submitted event, and:

```python
assert "secret-file-contents" not in caplog.text
```

- [ ] **Step 2: Run the failure matrix and verify RED**

Run:

```bash
/tmp/opencode/hermes-iroh-channel-test-venv/bin/python3 -m pytest -q tests/test_gateway_adapter.py -k 'attachment_staging_failure_is_all_or_nothing'
```

Expected: the new cases fail with `internal_error`, and the generic handler logger records the secret-bearing exception message.

- [ ] **Step 3: Catch the whole external staging boundary**

Change the staging handler from `except (OSError, ValueError) as exc:` to `except Exception as exc:`. Keep logging limited to `type(exc).__name__`, call `session.fail(transport.ERR_ATTACHMENT_REJECTED)`, and return before event creation. Do not broaden the later `adapter.handle_message` exception handler.

- [ ] **Step 4: Run gateway tests and verify GREEN**

Run:

```bash
/tmp/opencode/hermes-iroh-channel-test-venv/bin/python3 -m pytest -q tests/test_gateway_adapter.py
```

Expected: all pass and the secret-bearing message is absent from logs.

---

### Task 6: Verify review boundaries and update OpenSpec status

**Files:**
- Modify only after verification: `openspec/changes/add-attachment-support/tasks.md:41`

**Interfaces:**
- Consumes: all preceding task outputs.
- Produces: fresh full-suite evidence and task 5.4 marked complete only if every planning boundary holds.

- [ ] **Step 1: Run targeted and full verification**

Run:

```bash
/tmp/opencode/hermes-iroh-channel-test-venv/bin/python3 -m pytest -q tests/test_attachment_upload.py tests/test_prompt_read.py tests/test_server_guards.py tests/test_frames.py tests/test_import_hardening.py tests/test_gateway_adapter.py
/tmp/opencode/hermes-iroh-channel-test-venv/bin/python3 -m compileall -q .
/tmp/opencode/hermes-iroh-channel-test-venv/bin/python3 -m pytest -q
openspec validate --all
git diff --check
```

Expected: all commands exit zero; the only full-suite skips are the existing Iroh-SDK skips.

- [ ] **Step 2: Re-check the five planning boundaries in source and tests**

Confirm `ALPN == b"iroh-channel/1"`, legacy text tests still pass, `transport.py` has no Hermes imports, every upload failure/cancellation path releases `_upload_reservations`, and attachment staging logs no exception messages or bytes. Re-read the final diff for findings 1–5 and 7 and confirm each has a regression test.

- [ ] **Step 3: Mark task 5.4 and refresh apply instructions**

Only after Steps 1–2 pass, change the exact checkbox at `openspec/changes/add-attachment-support/tasks.md:41` from `- [ ]` to `- [x]`, then run:

```bash
openspec instructions apply --change add-attachment-support --json
```

Expected: 20/22 complete. Tasks 5.3 and 5.5 remain unchecked and blocked. Do not archive the change.
