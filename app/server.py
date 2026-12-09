#!/usr/bin/env python3
"""HTTP API for the SQLite WAL compactor (Python standard library only).

Endpoints
---------
POST /v1/wal                     upload one WAL (raw body or multipart file
                                 field "file"); returns the compaction report
                                 (201) or 400 when the WAL header is invalid
POST /v1/continue                build a continuation archive from two
                                 archives plus the first checkpointed main db
                                 (JSON, or one multipart request carrying the
                                 main db as the "file" part)
POST /v1/continue/maindb         upload a standalone first-round checkpointed
                                 main database (multipart "file" field)
GET  /v1/wal                     list jobs
GET  /v1/continue                list continuation jobs
GET  /v1/wal/{id}                job report (JSON)
GET  /v1/wal/{id}/wal            download the compacted standard SQLite WAL
GET  /v1/wal/{id}/original       download the uploaded original WAL
GET  /v1/wal/{id}/mapping        download the frame/commit mapping table (JSON)
GET  /v1/wal/{id}/mapping.csv    download the commit-frame mapping table (CSV)
GET  /v1/continue/{id}           continuation report (JSON)
GET  /v1/continue/{id}/wal       download the continuation standard SQLite WAL
GET  /v1/continue/{id}/mapping   download the combined mapping table (JSON)
GET  /v1/continue/{id}/mapping.csv  download the combined mapping table (CSV)
GET  /v1/continue/maindb/{id}    download an uploaded main database
GET  /healthz                    liveness probe

Configuration via environment: DATA_DIR (default ./data), PORT (default
8080), HOST (default 0.0.0.0), MAX_UPLOAD_BYTES (default 0 = unlimited).
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import sys
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

from walcompact import InvalidWalHeader, compact_wal
from walcontinue import ContinuationError, continue_archive

CHUNK = 1024 * 1024
CONTAINER_ID = re.compile(r"[0-9a-f]{32}")
DEFAULT_DATA_DIR = os.path.join(os.getcwd(), "data")


def _data_dir() -> str:
    return os.environ.get("DATA_DIR", DEFAULT_DATA_DIR)


def _jobs_dir() -> str:
    return os.path.join(_data_dir(), "jobs")


def _continuations_dir() -> str:
    return os.path.join(_data_dir(), "continuations")


def _maindbs_dir() -> str:
    return os.path.join(_data_dir(), "maindbs")


def _max_upload() -> int:
    return int(os.environ.get("MAX_UPLOAD_BYTES", "0"))


def _sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(CHUNK), b""):
            h.update(chunk)
    return h.hexdigest()


def _load_job_report(job_id: str):
    if not CONTAINER_ID.fullmatch(job_id):
        return None
    job_dir = os.path.join(_jobs_dir(), job_id)
    rp = os.path.join(job_dir, "report.json")
    if not os.path.isfile(rp):
        return None
    try:
        with open(rp, "r", encoding="utf-8") as f:
            return job_dir, json.load(f)
    except (OSError, ValueError):
        return None


def _write_report(directory: str, name: str, report: dict) -> None:
    tmp = os.path.join(directory, name + ".tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, os.path.join(directory, name))


def _receive_upload(ctype: str, length, reader, dst_path: str) -> None:
    """Store one upload (raw body or multipart 'file' field) at dst_path."""
    if ctype.startswith("multipart/form-data"):
        m = re.search(r'boundary=(?:"([^"]+)"|([^;]+))', ctype)
        if not m:
            raise BadUpload("missing multipart boundary")
        boundary = (m.group(1) or m.group(2)).strip().encode()
        _stream_multipart_file(reader, length, boundary, dst_path, _max_upload())
    else:
        _stream_to_file(reader, length, dst_path, _max_upload())


class UploadTooLarge(Exception):
    pass


class BadUpload(Exception):
    pass


def _stream_to_file(reader, length, dst_path, limit) -> int:
    """Read exactly *length* bytes (or until EOF when None) into dst_path."""
    written = 0
    with open(dst_path, "wb") as out:
        while True:
            if length is not None:
                remain = length - written
                if remain <= 0:
                    break
                chunk = reader.read(min(CHUNK, remain))
            else:
                chunk = reader.read(CHUNK)
            if not chunk:
                break
            written += len(chunk)
            if limit and written > limit:
                raise UploadTooLarge("upload exceeds %d bytes" % limit)
            out.write(chunk)
        out.flush()
        os.fsync(out.fileno())
    return written


def _parse_disposition(value: str) -> tuple:
    """Return (name, filename) from a Content-Disposition header value."""
    name = filename = None
    for piece in value.split(";"):
        piece = piece.strip()
        if piece.lower().startswith("name="):
            name = piece[5:].strip().strip('"')
        elif piece.lower().startswith("filename="):
            filename = piece[9:].strip().strip('"')
    return name, filename


def _parse_multipart(reader, length, boundary: bytes, file_sink, limit) -> dict:
    """Stream a multipart/form-data body into text fields and file parts.

    ``file_sink(name, filename)`` returns the path to write a file part to;
    files are replaced per request.  Text fields are held in memory with a
    1 MiB per-field cap.  Returns a dict with ``fields`` (name -> str) and
    ``files`` (name -> path).
    """
    delim = b"--" + boundary
    term = b"\r\n" + delim
    keep = len(term)
    buf = bytearray()
    fields = {}
    files = {}
    remaining = length
    state = "preamble"       # preamble -> after_delim -> headers -> body
    part = None
    out = None
    written = 0

    def refill():
        nonlocal remaining
        if remaining is not None:
            if remaining <= 0:
                return b""
            chunk = reader.read(min(CHUNK, remaining))
            if chunk:
                remaining -= len(chunk)
            return chunk
        return reader.read(CHUNK)

    def finish_part():
        nonlocal out, part, written
        if out is not None:
            out.flush()
            os.fsync(out.fileno())
            out.close()
            out = None
            files[part["name"]] = part["path"]
        elif part is not None:
            value = bytes(part["buf"])
            if len(value) > 1024 * 1024:
                raise BadUpload("multipart text field %r too large"
                                % part["name"])
            fields[part["name"]] = value.decode("utf-8", "replace")
        part = None
        written = 0

    while True:
        chunk = refill()
        if not chunk:
            break
        buf += chunk
        while True:
            if state == "preamble":
                i = buf.find(delim)
                if i < 0:
                    # keep enough tail to detect a boundary split across chunks
                    if len(buf) > len(delim) + 64:
                        del buf[:len(buf) - len(delim)]
                    break
                del buf[:i + len(delim)]
                state = "after_delim"
                continue
            if state == "after_delim":
                if len(buf) < 2:
                    break
                if buf[:2] == b"--":
                    del buf[:2]
                    # consume optional CRLF of the epilogue, then stop
                    if buf[:2] in (b"\r\n", b"\n"):
                        del buf[:2]
                    state = "done"
                    break
                if buf[:2] == b"\r\n":
                    del buf[:2]
                    state = "headers"
                    continue
                raise BadUpload("malformed multipart boundary")
            if state == "headers":
                j = buf.find(b"\r\n\r\n")
                if j < 0:
                    if len(buf) > 1024 * 1024:
                        raise BadUpload("multipart part headers too large")
                    break
                raw_headers = bytes(buf[:j]).decode("utf-8", "replace")
                del buf[:j + 4]
                name = filename = None
                for line in raw_headers.splitlines():
                    if line.lower().startswith("content-disposition:"):
                        name, filename = _parse_disposition(line.split(":", 1)[1])
                if not name:
                    raise BadUpload("multipart part without a name")
                part = {"name": name, "filename": filename}
                if filename is not None or name in ("file", "main_db", "maindb",
                                                    "main"):
                    path = file_sink(name, filename)
                    out = open(path, "wb")
                    part["path"] = path
                else:
                    part["buf"] = bytearray()
                state = "body"
                continue
            if state == "body":
                k = buf.find(term)
                if k >= 0:
                    payload = bytes(buf[:k])
                    del buf[:k + len(term)]
                    if out is not None:
                        written += len(payload)
                        if limit and written > limit:
                            raise UploadTooLarge(
                                "upload exceeds %d bytes" % limit)
                        out.write(payload)
                    else:
                        part["buf"].extend(payload)
                    finish_part()
                    state = "after_delim"
                    continue
                if len(buf) > keep:
                    payload = bytes(buf[:-keep])
                    del buf[:len(buf) - keep]
                    if out is not None:
                        written += len(payload)
                        if limit and written > limit:
                            raise UploadTooLarge(
                                "upload exceeds %d bytes" % limit)
                        out.write(payload)
                    else:
                        if len(part["buf"]) + len(payload) > 1024 * 1024:
                            raise BadUpload("multipart text field %r too large"
                                            % part["name"])
                        part["buf"].extend(payload)
                break
            break
        if state == "done":
            break
    if state != "done":
        if state == "body":
            finish_part()
        raise BadUpload("multipart terminator not found")
    return {"fields": fields, "files": files}


def _stream_multipart_file(reader, length, boundary: bytes, dst_path,
                           limit) -> int:
    """Stream a multipart body's file part content into *dst_path*."""
    state = {"used": False}

    def file_sink(name, filename):
        if state["used"]:
            raise BadUpload("multipart body contains more than one file part")
        state["used"] = True
        return dst_path

    _parse_multipart(reader, length, boundary, file_sink, limit)
    if not state["used"]:
        raise BadUpload("multipart body contains no file part")
    return os.path.getsize(dst_path)


class _ChunkedReader:
    """Decode an HTTP/1.1 chunked request body as a readable stream."""

    def __init__(self, rfile):
        self.rfile = rfile
        self.left = 0
        self.eof = False

    def read(self, n=CHUNK):
        if self.eof:
            return b""
        want = n if n and n > 0 else CHUNK
        out = bytearray()
        while len(out) < want:
            if self.left == 0:
                line = self.rfile.readline(65536)
                if not line:
                    self.eof = True
                    break
                try:
                    size = int(line.strip().split(b";")[0], 16)
                except ValueError:
                    raise BadUpload("malformed chunk size")
                if size == 0:
                    while True:  # consume trailers up to the blank line
                        t = self.rfile.readline(65536)
                        if t in (b"\r\n", b"\n", b""):
                            break
                    self.eof = True
                    break
                self.left = size
            data = self.rfile.read(min(self.left, want - len(out)))
            if not data:
                self.eof = True
                break
            self.left -= len(data)
            out += data
            if self.left == 0:
                self.rfile.read(2)  # trailing CRLF after each chunk
        return bytes(out)


class Handler(BaseHTTPRequestHandler):
    server_version = "WalCompactor/1.0"
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        sys.stderr.write("%s - %s\n" % (self.address_string(), fmt % args))

    # ---------------- response helpers ----------------
    def _send_json(self, code, obj):
        body = json.dumps(obj, indent=2).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _send_file(self, path, ctype, download_name=None):
        if not os.path.isfile(path):
            return self._error(404, "not_found", "artifact missing")
        size = os.path.getsize(path)
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(size))
        if download_name:
            self.send_header("Content-Disposition",
                             'attachment; filename="%s"' % download_name)
        self.end_headers()
        with open(path, "rb") as f:
            shutil.copyfileobj(f, self.wfile, CHUNK)

    def _error(self, code, err, detail):
        self._send_json(code, {"error": err, "detail": detail})

    # ---------------- POST body plumbing ----------------
    def _body_reader(self):
        """Return (reader, length) or None after sending the error response."""
        clen = self.headers.get("Content-Length")
        if self.headers.get("Transfer-Encoding", "").lower() == "chunked":
            return _ChunkedReader(self.rfile), None
        if clen is None:
            self._error(411, "length_required",
                        "Content-Length or chunked Transfer-Encoding required")
            return None
        try:
            return self.rfile, int(clen)
        except ValueError:
            self._error(400, "bad_request", "invalid Content-Length")
            return None

    def _read_json_body(self, reader, length, limit=4 * 1024 * 1024):
        if length is not None and length > limit:
            raise BadUpload("JSON request body exceeds %d bytes" % limit)
        buf = bytearray()
        while True:
            if length is not None:
                if len(buf) >= length:
                    break
                chunk = reader.read(min(CHUNK, length - len(buf)))
            else:
                chunk = reader.read(CHUNK)
            if not chunk:
                break
            buf += chunk
            if len(buf) > limit:
                raise BadUpload("JSON request body exceeds %d bytes" % limit)
        try:
            obj = json.loads(bytes(buf))
        except ValueError:
            raise BadUpload("request body is not valid JSON")
        if not isinstance(obj, dict):
            raise BadUpload("request body must be a JSON object")
        return obj

    def _receive(self, reader, length, dst_path):
        ctype = self.headers.get("Content-Type", "")
        _receive_upload(ctype, length, reader, dst_path)

    def _receive_or_multipart(self, reader, length, dst_path):
        """Receive exactly one file part (raw body or multipart)."""
        ctype = self.headers.get("Content-Type", "")
        if not ctype.startswith("multipart/form-data"):
            return _receive_upload(ctype, length, reader, dst_path)

        state = {"used": False}

        def file_sink(name, filename):
            if state["used"]:
                raise BadUpload("unexpected second file part %r" % name)
            state["used"] = True
            return dst_path

        _parse_multipart(reader, length, self._multipart_boundary(),
                         file_sink, _max_upload())
        if not state["used"]:
            raise BadUpload("multipart body contains no file part")

    def _multipart_boundary(self):
        ctype = self.headers.get("Content-Type", "")
        if not ctype.startswith("multipart/form-data"):
            return None
        m = re.search(r'boundary=(?:"([^"]+)"|([^;]+))', ctype)
        if not m:
            raise BadUpload("missing multipart boundary")
        return (m.group(1) or m.group(2)).strip().encode()

    # ---------------- POST /v1/wal ----------------
    def do_POST(self):
        # The connection is closed after each POST: error paths may leave
        # unread body bytes, and multipart parsing stops at the terminator.
        self.close_connection = True
        path = urlsplit(self.path).path
        if path in ("/v1/wal", "/v1/jobs"):
            return self._post_wal()
        if path == "/v1/continue":
            return self._post_continue()
        if path == "/v1/continue/maindb":
            return self._post_continue_maindb()
        return self._error(404, "not_found", "unknown endpoint")

    def _post_wal(self):
        br = self._body_reader()
        if br is None:
            return
        reader, length = br

        job_id = uuid.uuid4().hex
        job_dir = os.path.join(_jobs_dir(), job_id)
        os.makedirs(job_dir)
        orig = os.path.join(job_dir, "original.wal")
        try:
            self._receive(reader, length, orig)
        except UploadTooLarge as e:
            shutil.rmtree(job_dir, ignore_errors=True)
            return self._error(413, "upload_too_large", str(e))
        except (BadUpload, ValueError) as e:
            shutil.rmtree(job_dir, ignore_errors=True)
            return self._error(400, "bad_upload", str(e))

        os.chmod(orig, 0o444)  # the original is immutable from here on

        try:
            report = compact_wal(orig,
                                 os.path.join(job_dir, "compacted.wal"),
                                 os.path.join(job_dir, "mapping.json"),
                                 os.path.join(job_dir, "mapping.csv"))
        except InvalidWalHeader as e:
            shutil.rmtree(job_dir, ignore_errors=True)  # rejected, not archived
            return self._error(400, "invalid_wal_header", str(e))
        except OSError as e:
            shutil.rmtree(job_dir, ignore_errors=True)
            return self._error(500, "compaction_failed", str(e))

        report["job_id"] = job_id
        report["created_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        report["downloads"] = {
            "wal": "/v1/wal/%s/wal" % job_id,
            "original": "/v1/wal/%s/original" % job_id,
            "mapping_json": "/v1/wal/%s/mapping" % job_id,
            "mapping_csv": "/v1/wal/%s/mapping.csv" % job_id,
            "report": "/v1/wal/%s" % job_id,
        }
        _write_report(job_dir, "report.json", report)
        self._send_json(201, report)

    # ---------------- POST /v1/continue ----------------
    def _post_continue_maindb(self):
        br = self._body_reader()
        if br is None:
            return
        reader, length = br

        maindb_id = uuid.uuid4().hex
        mdir = os.path.join(_maindbs_dir(), maindb_id)
        os.makedirs(mdir)
        dst = os.path.join(mdir, "main.db")
        try:
            self._receive_or_multipart(reader, length, dst)
        except UploadTooLarge as e:
            shutil.rmtree(mdir, ignore_errors=True)
            return self._error(413, "upload_too_large", str(e))
        except (BadUpload, ValueError) as e:
            shutil.rmtree(mdir, ignore_errors=True)
            return self._error(400, "bad_upload", str(e))
        if os.path.getsize(dst) == 0:
            shutil.rmtree(mdir, ignore_errors=True)
            return self._error(400, "bad_main_db", "empty main database")
        os.chmod(dst, 0o444)
        sha = _sha256_file(dst)
        rep = {
            "maindb_id": maindb_id,
            "size_bytes": os.path.getsize(dst),
            "sha256": sha,
            "created_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "downloads": {"main_db": "/v1/continue/maindb/%s" % maindb_id},
        }
        _write_report(mdir, "report.json", rep)
        self._send_json(201, rep)

    def _post_continue(self):
        br = self._body_reader()
        if br is None:
            return
        reader, length = br

        # The request is JSON, or multipart with the first-round checkpointed
        # main database as the "file" (or "main_db") part and the remaining
        # fields as text parts.
        maindb_id = None
        mdir = None
        tmp_dir = None
        try:
            boundary = self._multipart_boundary()
            if boundary is None:
                req = self._read_json_body(reader, length)
            else:
                tmp_dir = os.path.join(_maindbs_dir(),
                                       "incoming-" + uuid.uuid4().hex)
                os.makedirs(tmp_dir)
                tmp_path = os.path.join(tmp_dir, "main.db")

                def file_sink(name, filename):
                    return tmp_path

                parsed = _parse_multipart(reader, length, boundary,
                                          file_sink, _max_upload())
                req = {}
                archives = []
                for k in ("archive_1", "archive_2", "archive1", "archive2"):
                    if k in parsed["fields"]:
                        archives.append(parsed["fields"][k])
                if "archives" in parsed["fields"]:
                    raw = parsed["fields"]["archives"]
                    try:
                        req["archives"] = json.loads(raw)
                    except ValueError:
                        raise BadUpload("archives field is not valid JSON")
                if archives:
                    ids = []
                    for raw in archives:
                        raw = raw.strip()
                        obj = None
                        if raw.startswith("{"):
                            try:
                                obj = json.loads(raw)
                            except ValueError:
                                raise BadUpload("archive field is not valid JSON")
                        if isinstance(obj, dict):
                            ids.append(obj)
                        else:
                            ids.append({"archive_id": raw})
                    req["archives"] = ids
                for k in ("checkpointed_main_sha256", "main_db_sha256"):
                    if k in parsed["fields"]:
                        req[k] = parsed["fields"][k]
                if "archive_ids" in parsed["fields"]:
                    try:
                        req["archive_ids"] = json.loads(
                            parsed["fields"]["archive_ids"])
                    except ValueError:
                        raise BadUpload("archive_ids field is not valid JSON")
                if os.path.isfile(tmp_path):
                    maindb_id = uuid.uuid4().hex
                    mdir = os.path.join(_maindbs_dir(), maindb_id)
                    os.makedirs(mdir)
                    os.replace(tmp_path, os.path.join(mdir, "main.db"))
                    os.chmod(os.path.join(mdir, "main.db"), 0o444)
                    rep = {
                        "maindb_id": maindb_id,
                        "size_bytes": os.path.getsize(
                            os.path.join(mdir, "main.db")),
                        "sha256": _sha256_file(os.path.join(mdir, "main.db")),
                        "created_at": time.strftime("%Y-%m-%dT%H:%M:%SZ",
                                                    time.gmtime()),
                        "downloads": {
                            "main_db": "/v1/continue/maindb/%s" % maindb_id},
                    }
                    _write_report(mdir, "report.json", rep)
                    req["main_db_id"] = maindb_id
        except UploadTooLarge as e:
            return self._error(413, "upload_too_large", str(e))
        except (BadUpload, ValueError, OSError) as e:
            return self._error(400, "bad_upload", str(e))
        finally:
            if tmp_dir is not None:
                shutil.rmtree(tmp_dir, ignore_errors=True)

        archives = req.get("archives")
        if archives is None and "archive_ids" in req:
            archives = req.get("archive_ids")
        if archives is None and "archive_1" in req and "archive_2" in req:
            archives = [req["archive_1"], req["archive_2"]]
        if isinstance(archives, list):
            # plain archive ids are accepted in addition to objects
            archives = [{"archive_id": a} if isinstance(a, str) else a
                        for a in archives]
        if not isinstance(archives, list) or len(archives) != 2 or \
                not all(isinstance(a, dict) for a in archives):
            return self._error(400, "bad_request",
                               "archives must be a list of two objects (or "
                               "archive ids) in chronological order")
        expected = req.get("checkpointed_main_sha256")
        if not isinstance(expected, str) or not expected.strip():
            return self._error(400, "bad_request",
                               "checkpointed_main_sha256 is required")
        maindb_id = req.get("main_db_id") or maindb_id
        if not isinstance(maindb_id, str) or \
                not CONTAINER_ID.fullmatch(maindb_id):
            return self._error(400, "bad_request",
                               "main_db_id is required (upload the first-round "
                               "checkpointed main database via "
                               "POST /v1/continue/maindb)")
        mdir = os.path.join(_maindbs_dir(), maindb_id)
        maindb_path = os.path.join(mdir, "main.db")
        if not os.path.isfile(maindb_path):
            return self._error(404, "unknown_main_db",
                               "no such uploaded main database")
        maindb_sha = _sha256_file(maindb_path)
        supplied_sha = req.get("main_db_sha256")
        if supplied_sha is not None and \
                supplied_sha.strip().lower() != maindb_sha:
            return self._error(
                422, "main_db_sha256_mismatch",
                "uploaded main database SHA-256 is %s, request says %s"
                % (maindb_sha, supplied_sha))

        archive_refs = []
        archive_info = []
        for n, a in enumerate(archives):
            aid = a.get("archive_id")
            loaded = _load_job_report(aid) if isinstance(aid, str) else None
            if loaded is None:
                return self._send_continue_failure(
                    "unknown_archive",
                    "round %d archive_id is not a known archive" % (n + 1),
                    archive_info, 404)
            job_dir, jr = loaded
            sha_expected = a.get("original_sha256")
            if sha_expected is not None:
                actual = _sha256_file(os.path.join(job_dir, "original.wal"))
                if sha_expected.strip().lower() != actual:
                    return self._send_continue_failure(
                        "original_sha256_mismatch",
                        "round %d archive %s original WAL SHA-256 is %s, "
                        "request says %s" % (n + 1, aid, actual, sha_expected),
                        archive_info, 422)
            archive_info.append({
                "round": n + 1,
                "archive_id": aid,
                "result": jr.get("result"),
                "original_sha256": jr.get("original", {}).get("sha256"),
                "downloads": {
                    "original": "/v1/wal/%s/original" % aid,
                    "wal": "/v1/wal/%s/wal" % aid,
                    "mapping_json": "/v1/wal/%s/mapping" % aid,
                    "mapping_csv": "/v1/wal/%s/mapping.csv" % aid,
                    "report": "/v1/wal/%s" % aid,
                },
            })
            archive_refs.append({
                "archive_id": aid,
                "job_dir": job_dir,
                "result": jr.get("result"),
                "original_sha256": jr.get("original", {}).get("sha256"),
            })

        cont_id = uuid.uuid4().hex
        cdir = os.path.join(_continuations_dir(), cont_id)
        os.makedirs(cdir)
        try:
            report = continue_archive(
                archive_refs, maindb_path, expected,
                os.path.join(cdir, "continued.wal"),
                os.path.join(cdir, "mapping.json"),
                os.path.join(cdir, "mapping.csv"))
        except ContinuationError as e:
            shutil.rmtree(cdir, ignore_errors=True)
            if e.reason == "unknown_archive":
                return self._error(404, e.reason, e.detail)
            return self._send_continue_failure(e.reason, e.detail,
                                               archive_info)
        except OSError as e:
            shutil.rmtree(cdir, ignore_errors=True)
            return self._error(500, "continuation_failed", str(e))

        report["continuation_id"] = cont_id
        report["created_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        report["archives"] = archive_info
        report["main_db"].update({"id": maindb_id,
                                  "sha256_uploaded": maindb_sha,
                                  "size_bytes": os.path.getsize(maindb_path)})
        report["downloads"] = {
            "wal": "/v1/continue/%s/wal" % cont_id,
            "mapping_json": "/v1/continue/%s/mapping" % cont_id,
            "mapping_csv": "/v1/continue/%s/mapping.csv" % cont_id,
            "report": "/v1/continue/%s" % cont_id,
        }
        _write_report(cdir, "report.json", report)
        self._send_json(201, report)

    def _send_continue_failure(self, reason, detail, archive_info, code=422):
        self._send_json(code, {
            "error": reason,
            "detail": detail,
            "archives": archive_info,
            "note": "source archives were not modified and remain "
                    "downloadable",
        })

    # ---------------- GET ----------------
    def do_GET(self):
        path = urlsplit(self.path).path
        if path in ("/healthz", "/health"):
            return self._send_json(200, {"status": "ok"})
        if path == "/":
            return self._send_json(200, {
                "service": "wal-compactor",
                "endpoints": {
                    "POST /v1/wal": "upload one WAL (raw body or multipart "
                                    "file field), returns the report",
                    "POST /v1/continue": "build a two-round continuation "
                                         "archive (JSON request)",
                    "POST /v1/continue/maindb": "upload the first-round "
                                                "checkpointed main database",
                    "GET /v1/wal": "list jobs",
                    "GET /v1/continue": "list continuation jobs",
                    "GET /v1/wal/{id}": "job report",
                    "GET /v1/wal/{id}/wal": "compacted standard SQLite WAL",
                    "GET /v1/wal/{id}/original": "uploaded original WAL",
                    "GET /v1/wal/{id}/mapping": "frame/commit mapping (JSON)",
                    "GET /v1/wal/{id}/mapping.csv": "commit mapping (CSV)",
                    "GET /v1/continue/{id}": "continuation report",
                    "GET /v1/continue/{id}/wal": "continuation WAL",
                    "GET /v1/continue/{id}/mapping": "combined mapping (JSON)",
                    "GET /v1/continue/{id}/mapping.csv": "combined mapping (CSV)",
                    "GET /v1/continue/maindb/{id}": "uploaded main database",
                },
            })
        if path in ("/v1/wal", "/v1/jobs"):
            return self._list_jobs()
        if path in ("/v1/continue", "/v1/continuations"):
            return self._list_continuations()
        m = re.fullmatch(
            r"/v1/(wal|jobs|continue)/([0-9a-f]{32})"
            r"(?:/(wal|mapping|mapping\.csv|report|original))?", path)
        if not m:
            m2 = re.fullmatch(r"/v1/continue/maindb/([0-9a-f]{32})", path)
            if not m2:
                return self._error(404, "not_found", "unknown endpoint")
            return self._send_file(
                os.path.join(_maindbs_dir(), m2.group(1), "main.db"),
                "application/octet-stream",
                "main-%s.db" % m2.group(1))
        kind, cid, what = m.group(1), m.group(2), m.group(3) or "report"
        if kind == "continue":
            return self._get_continuation(cid, what)

        job_dir = os.path.join(_jobs_dir(), cid)
        if not os.path.isdir(job_dir):
            return self._error(404, "not_found", "no such job")
        if what == "report":
            return self._send_file(os.path.join(job_dir, "report.json"),
                                   "application/json")
        if what == "wal":
            return self._send_file(os.path.join(job_dir, "compacted.wal"),
                                   "application/octet-stream",
                                   "compacted-%s.wal" % cid)
        if what == "original":
            return self._send_file(os.path.join(job_dir, "original.wal"),
                                   "application/octet-stream",
                                   "original-%s.wal" % cid)
        if what == "mapping":
            return self._send_file(os.path.join(job_dir, "mapping.json"),
                                   "application/json",
                                   "mapping-%s.json" % cid)
        if what == "mapping.csv":
            return self._send_file(os.path.join(job_dir, "mapping.csv"),
                                   "text/csv", "mapping-%s.csv" % cid)

    def _get_continuation(self, cid, what):
        cdir = os.path.join(_continuations_dir(), cid)
        if not os.path.isdir(cdir):
            return self._error(404, "not_found", "no such continuation")
        if what == "original":
            return self._error(404, "not_found", "unknown endpoint")
        if what == "report":
            return self._send_file(os.path.join(cdir, "report.json"),
                                   "application/json")
        if what == "wal":
            return self._send_file(os.path.join(cdir, "continued.wal"),
                                   "application/octet-stream",
                                   "continued-%s.wal" % cid)
        if what == "mapping":
            return self._send_file(os.path.join(cdir, "mapping.json"),
                                   "application/json",
                                   "continuation-mapping-%s.json" % cid)
        if what == "mapping.csv":
            return self._send_file(os.path.join(cdir, "mapping.csv"),
                                   "text/csv",
                                   "continuation-mapping-%s.csv" % cid)

    def _list_jobs(self):
        jobs = []
        root = _jobs_dir()
        if os.path.isdir(root):
            for name in sorted(os.listdir(root)):
                rp = os.path.join(root, name, "report.json")
                if not os.path.isfile(rp):
                    continue
                try:
                    with open(rp, "r", encoding="utf-8") as f:
                        r = json.load(f)
                    jobs.append({
                        "job_id": r.get("job_id", name),
                        "created_at": r.get("created_at"),
                        "result": r.get("result"),
                        "stop_reason": r.get("stop", {}).get("reason"),
                        "original_size_bytes": r.get("original", {}).get("size_bytes"),
                        "compacted_size_bytes": r.get("compacted", {}).get("size_bytes"),
                    })
                except (OSError, ValueError):
                    continue
        self._send_json(200, {"jobs": jobs})

    def _list_continuations(self):
        items = []
        root = _continuations_dir()
        if os.path.isdir(root):
            for name in sorted(os.listdir(root)):
                rp = os.path.join(root, name, "report.json")
                if not os.path.isfile(rp):
                    continue
                try:
                    with open(rp, "r", encoding="utf-8") as f:
                        r = json.load(f)
                    items.append({
                        "continuation_id": r.get("continuation_id", name),
                        "created_at": r.get("created_at"),
                        "result": r.get("result"),
                        "archives": [a.get("archive_id")
                                     for a in r.get("archives", [])],
                        "transactions_committed":
                            r.get("counts", {}).get("transactions_committed"),
                        "compacted_size_bytes":
                            r.get("compacted", {}).get("size_bytes"),
                    })
                except (OSError, ValueError):
                    continue
        self._send_json(200, {"continuations": items})


def main():
    host = os.environ.get("HOST", "0.0.0.0")
    port = int(os.environ.get("PORT", "8080"))
    os.makedirs(_jobs_dir(), exist_ok=True)
    os.makedirs(_continuations_dir(), exist_ok=True)
    os.makedirs(_maindbs_dir(), exist_ok=True)
    srv = ThreadingHTTPServer((host, port), Handler)
    srv.daemon_threads = True
    sys.stderr.write("wal-compactor listening on %s:%d (data dir %s)\n"
                     % (host, port, _data_dir()))
    sys.stderr.flush()
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
