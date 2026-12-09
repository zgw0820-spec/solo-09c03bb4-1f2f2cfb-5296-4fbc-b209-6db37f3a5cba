#!/usr/bin/env python3
"""Two-round continuation archive for the SQLite WAL compactor.

The field station archives one WAL *before* a checkpoint and one WAL *after*
that checkpoint.  The centre holds the first round's checkpointed main
database and wants a single standard WAL that can be replayed on that main
database to see the commits of both rounds.

This module:

* validates that both referenced archives are complete (``result == "ok"``),
  contain at least one commit and use 4 KiB pages;
* recovers the database image at the first round's last commit by overlaying
  the first round's compacted WAL on the first checkpointed main database and
  compares its SHA-256 with the digest on the hand-over sheet (the second
  checkpointed main database).  The comparison is fully streaming: memory is
  O(number of pages), independent of the main database size;
* builds a single standard SQLite WAL consisting of the first round's
  compacted frames followed by the second round's frames re-salted and
  re-checksummed into the first WAL generation.  Replay therefore starts from
  the first main database and passes through every commit of both rounds;
* writes a mapping table that locates every commit of the product by the
  original archive id and the original commit frame number.

If the digest does not match, or any precondition fails, ``ContinuationError``
is raised with a machine-readable ``reason``; callers should keep the source
archives untouched.
"""

from __future__ import annotations

import hashlib
import json
import os
import struct

from walcompact import (FRAME_HDRSIZE, IO_BUF, InvalidWalHeader, WalHeader,
                        wal_checksum)

REQUIRED_PAGE_SIZE = 4096
FRAME_NUMBERING = "1-based; frame N starts at byte offset 32+(N-1)*frame_size"


class ContinuationError(Exception):
    """A continuation request cannot be served.

    ``reason`` is one of: ``unknown_archive``, ``incomplete_archive``,
    ``no_commit``, ``page_size_mismatch``, ``bad_main_db``,
    ``digest_mismatch``, ``invalid_chain``.
    """

    def __init__(self, reason: str, detail: str):
        super().__init__(detail)
        self.reason = reason
        self.detail = detail


def _load_mapping(path: str, label: str) -> dict:
    try:
        with open(path, "r", encoding="utf-8") as f:
            m = json.load(f)
    except (OSError, ValueError) as e:
        raise ContinuationError("invalid_chain",
                                "%s mapping table unreadable: %s" % (label, e))
    if not isinstance(m.get("commits"), list) or \
            not isinstance(m.get("frames"), list):
        raise ContinuationError("invalid_chain",
                                "%s mapping table is malformed" % label)
    return m


def _read_compacted_header(path: str, label: str) -> WalHeader:
    try:
        with open(path, "rb") as f:
            raw = f.read(32)
        return WalHeader(raw)
    except (InvalidWalHeader, OSError) as e:
        raise ContinuationError("invalid_chain",
                                "%s compacted WAL header invalid: %s" % (label, e))


def _recovery_index(wal_path: str, upto_frame: int, page_size: int) -> tuple:
    """Return (page_count, page-index) at commit frame *upto_frame*.

    ``page-index`` maps page number -> last frame number <= upto_frame that
    wrote it; ``page_count`` is the ``nTruncate`` of that commit frame.
    """
    index = {}
    page_count = 0
    frame_size = FRAME_HDRSIZE + page_size
    try:
        with open(wal_path, "rb") as f:
            for frame_no in range(1, upto_frame + 1):
                f.seek(32 + (frame_no - 1) * frame_size)
                fh = f.read(FRAME_HDRSIZE)
                if len(fh) < FRAME_HDRSIZE:
                    raise ContinuationError(
                        "invalid_chain",
                        "compacted WAL ends before commit frame %d" % upto_frame)
                pgno, ntrunc = struct.unpack(">2I", fh[:8])
                index[pgno] = frame_no
                if ntrunc:
                    page_count = ntrunc
    except OSError as e:
        raise ContinuationError("invalid_chain", "cannot read compacted WAL: %s" % e)
    if not page_count:
        raise ContinuationError("invalid_chain",
                                "commit frame %d carries no database size"
                                % upto_frame)
    return page_count, index


def _page_at(f, frame_no: int, page_size: int) -> bytes:
    """Page bytes of 1-based *frame_no* in the compacted WAL."""
    f.seek(32 + (frame_no - 1) * (FRAME_HDRSIZE + page_size) + FRAME_HDRSIZE)
    data = f.read(page_size)
    if len(data) < page_size:
        raise ContinuationError("invalid_chain",
                                "short page data at frame %d" % frame_no)
    return data


def _recovered_sha256(main_db: str, compacted_wal: str, page_count: int,
                      index: dict, page_size: int) -> str:
    """Streaming SHA-256 of the database image at a commit.

    The image is the first *page_count* pages of *main_db*; every page present
    in *index* (page no -> frame no) is replaced by the compacted WAL's image
    at that frame.  Only one page is held in memory at a time.
    """
    h = hashlib.sha256()
    try:
        with open(compacted_wal, "rb") as f, open(main_db, "rb") as mf:
            for pg in range(1, page_count + 1):
                frame_no = index.get(pg)
                if frame_no is not None:
                    data = _page_at(f, frame_no, page_size)
                else:
                    mf.seek((pg - 1) * page_size)
                    data = mf.read(page_size)
                    if len(data) < page_size:
                        raise ContinuationError(
                            "bad_main_db",
                            "first-round main database has only %d pages, "
                            "need %d" % ((pg - 1), page_count))
                h.update(data)
    except OSError as e:
        raise ContinuationError("bad_main_db",
                                "cannot read first-round main database: %s" % e)
    return h.hexdigest()


def continue_archive(archives: list, main_db: str, expected_sha256: str,
                     dst_wal_path: str, mapping_json_path: str,
                     mapping_csv_path: str | None = None) -> dict:
    """Build a continuation WAL from two archives and a checkpointed main db.

    *archives* is a list of two dicts in chronological order, each with
    ``archive_id``, ``job_dir`` and ``result``.  The archives' compacted WALs
    and mapping tables are read from their job directories.

    Raises ContinuationError when the request cannot be served.
    """
    if len(archives) != 2:
        raise ContinuationError("unknown_archive",
                                "exactly two archives are required")
    refs = []
    for n, a in enumerate(archives):
        refs.append({"archive_id": a.get("archive_id"),
                     "job_dir": a.get("job_dir"),
                     "result": a.get("result")})

    for n, ref in enumerate(refs):
        if ref["archive_id"] is None or ref["job_dir"] is None:
            raise ContinuationError("unknown_archive",
                                    "round %d archive reference missing" % (n + 1))
        if ref["result"] != "ok":
            raise ContinuationError(
                "incomplete_archive",
                "round %d archive %s did not archive completely (result=%s)"
                % (n + 1, ref["archive_id"], ref["result"]))
        orig = os.path.join(ref["job_dir"], "original.wal")
        comp = os.path.join(ref["job_dir"], "compacted.wal")
        mpath = os.path.join(ref["job_dir"], "mapping.json")
        for p in (orig, comp, mpath):
            if not os.path.isfile(p):
                raise ContinuationError(
                    "unknown_archive",
                    "round %d archive %s incomplete: %s missing"
                    % (n + 1, ref["archive_id"], os.path.basename(p)))
        mapping = _load_mapping(mpath, "round %d" % (n + 1))
        if len(mapping["commits"]) == 0:
            raise ContinuationError(
                "no_commit",
                "round %d archive %s contains no committed transaction"
                % (n + 1, ref["archive_id"]))
        ref["original"] = orig
        ref["compacted"] = comp
        ref["mapping"] = mapping

    # ---- WAL headers / page size ------------------------------------------------
    h1 = _read_compacted_header(refs[0]["compacted"], "round 1")
    h2 = _read_compacted_header(refs[1]["compacted"], "round 2")
    if h1.page_size != h2.page_size:
        raise ContinuationError(
            "page_size_mismatch",
            "round page sizes differ: %d vs %d" % (h1.page_size, h2.page_size))
    if h1.page_size != REQUIRED_PAGE_SIZE:
        raise ContinuationError(
            "page_size_mismatch",
            "continuation requires 4 KiB pages, archives use %d" % h1.page_size)
    # The two rounds belong to different WAL generations; the second round's
    # header salts must differ from the first round's, otherwise the "second"
    # round is actually the same generation and the request is malformed.
    if (h2.salt1, h2.salt2) == (h1.salt1, h1.salt2):
        raise ContinuationError(
            "invalid_chain",
            "rounds 1 and 2 share WAL salts; they are not separate log "
            "generations (was there a checkpoint between them?)")
    if (h2.checkpoint_seq <= h1.checkpoint_seq):
        raise ContinuationError(
            "invalid_chain",
            "round 2 checkpoint sequence %d does not follow round 1's %d"
            % (h2.checkpoint_seq, h1.checkpoint_seq))
    ps = h1.page_size
    frame_size = FRAME_HDRSIZE + ps

    m1 = refs[0]["mapping"]
    m2 = refs[1]["mapping"]
    if m1.get("page_size") != ps or m2.get("page_size") != ps:
        raise ContinuationError("page_size_mismatch",
                                "mapping tables disagree with the WAL page size")

    last1 = m1["commits"][-1]
    upto = last1["new_commit_frame"]
    if upto != len(m1["frames"]):
        raise ContinuationError(
            "invalid_chain",
            "round 1 compacted WAL has trailing frames after its last commit")

    # ---- recovery digest of the first round's last commit ---------------------
    page_count, index = _recovery_index(refs[0]["compacted"], upto, ps)
    digest = _recovered_sha256(main_db, refs[0]["compacted"], page_count,
                               index, ps)
    expected = (expected_sha256 or "").strip().lower()
    if len(expected) != 64 or any(c not in "0123456789abcdef" for c in expected):
        raise ContinuationError("digest_mismatch",
                                "hand-over SHA-256 is not a 64-digit hex digest")
    if digest != expected:
        raise ContinuationError(
            "digest_mismatch",
            "main database at the first round's last commit has SHA-256 %s, "
            "hand-over sheet says %s" % (digest, expected))

    # ---- build the continuation WAL --------------------------------------------
    n1 = len(m1["frames"])
    n2 = len(m2["frames"])
    dst_hash = hashlib.sha256()
    with open(refs[0]["compacted"], "rb") as f1, \
            open(refs[1]["compacted"], "rb") as f2, \
            open(dst_wal_path, "wb", buffering=IO_BUF) as out:
        # Header of the first generation, verbatim (salts, checkpoint seq).
        f1.seek(0)
        header_raw = f1.read(32)
        out.write(header_raw)
        dst_hash.update(header_raw)
        s0, s1 = h1.cksum1, h1.cksum2

        # Round 1 frames: their checksum chain already ends at the last commit;
        # copy verbatim so both the header and its chain stay intact.  The
        # stored checksums are verified while copying.
        for frame_no in range(1, n1 + 1):
            f1.seek(32 + (frame_no - 1) * frame_size)
            fh = f1.read(FRAME_HDRSIZE)
            data = f1.read(ps)
            if len(fh) < FRAME_HDRSIZE or len(data) < ps:
                raise ContinuationError("invalid_chain",
                                        "round 1 compacted WAL truncated")
            pgno, ntrunc, fs1, fs2, fc1, fc2 = struct.unpack(">6I", fh)
            if (fs1, fs2) != (h1.salt1, h1.salt2):
                raise ContinuationError(
                    "invalid_chain",
                    "round 1 frame %d salts do not match its WAL header"
                    % frame_no)
            s0, s1 = wal_checksum(fh[:8], s0, s1, h1.big_endian)
            s0, s1 = wal_checksum(data, s0, s1, h1.big_endian)
            if (s0, s1) != (fc1, fc2):
                raise ContinuationError(
                    "invalid_chain",
                    "round 1 frame %d fails its frame checksum" % frame_no)
            out.write(fh)
            out.write(data)
            dst_hash.update(fh)
            dst_hash.update(data)

        # Round 2 frames: re-salt/re-checksum into the first generation.
        # The original chain is verified against the round-2 header first.
        r2_s0, r2_s1 = h2.cksum1, h2.cksum2
        for frame_no in range(1, n2 + 1):
            f2.seek(32 + (frame_no - 1) * frame_size)
            fh = f2.read(FRAME_HDRSIZE)
            data = f2.read(ps)
            if len(fh) < FRAME_HDRSIZE or len(data) < ps:
                raise ContinuationError("invalid_chain",
                                        "round 2 compacted WAL truncated")
            pgno, ntrunc, fs1, fs2, fc1, fc2 = struct.unpack(">6I", fh)
            if (fs1, fs2) != (h2.salt1, h2.salt2):
                raise ContinuationError(
                    "invalid_chain",
                    "round 2 frame %d salts do not match its WAL header"
                    % frame_no)
            r2_s0, r2_s1 = wal_checksum(fh[:8], r2_s0, r2_s1, h2.big_endian)
            r2_s0, r2_s1 = wal_checksum(data, r2_s0, r2_s1, h2.big_endian)
            if (r2_s0, r2_s1) != (fc1, fc2):
                raise ContinuationError(
                    "invalid_chain",
                    "round 2 frame %d fails its frame checksum" % frame_no)
            s0, s1 = wal_checksum(struct.pack(">2I", pgno, ntrunc), s0, s1,
                                  h1.big_endian)
            s0, s1 = wal_checksum(data, s0, s1, h1.big_endian)
            rec = struct.pack(">6I", pgno, ntrunc, h1.salt1, h1.salt2, s0, s1)
            out.write(rec)
            out.write(data)
            dst_hash.update(rec)
            dst_hash.update(data)
        out.flush()
        os.fsync(out.fileno())

    # ---- mapping table ---------------------------------------------------------
    commits = []
    tx = 0
    for label, mapping, base_new in ((1, m1, 0), (2, m2, n1)):
        for c in mapping["commits"]:
            tx += 1
            commits.append({
                "tx": tx,
                "round": label,
                "archive_id": refs[label - 1]["archive_id"],
                "original_tx_first_frame": c["original_tx_first_frame"],
                "original_commit_frame": c["original_commit_frame"],
                "new_tx_first_frame": base_new + c["new_tx_first_frame"],
                "new_commit_frame": base_new + c["new_commit_frame"],
                "db_size_pages": c["db_size_pages"],
            })

    rounds = [{"round": i + 1,
               "archive_id": r["archive_id"],
               "commits": len(r["mapping"]["commits"]),
               "frames": len(r["mapping"]["frames"])}
              for i, r in enumerate(refs)]
    summary = {"transactions_committed": len(commits),
               "frames_kept": n1 + n2,
               "rounds": rounds}

    with open(mapping_json_path, "w", encoding="utf-8") as mj:
        mj.write('{\n"format": "wal-continuation-map/1",\n')
        mj.write('"page_size": %d,\n"frame_size": %d,\n' % (ps, frame_size))
        mj.write('"frame_numbering": %s,\n' % json.dumps(FRAME_NUMBERING))
        mj.write('"wal_header": %s,\n' % json.dumps(h1.info()))
        mj.write('"main_db": {"sha256_expected": %s, '
                 '"sha256_at_last_commit_round1": %s},\n'
                 % (json.dumps(expected), json.dumps(digest)))
        mj.write('"summary": %s,\n' % json.dumps(summary))
        mj.write('"commits": [\n')
        for i, c in enumerate(commits):
            mj.write(("" if i == 0 else ",\n") + json.dumps(c))
        mj.write("\n]\n}\n")
        mj.flush()
        os.fsync(mj.fileno())

    if mapping_csv_path:
        with open(mapping_csv_path, "w", encoding="utf-8", newline="") as cf:
            cf.write("tx,round,archive_id,original_tx_first_frame,"
                     "original_commit_frame,new_tx_first_frame,"
                     "new_commit_frame,db_size_pages\n")
            for c in commits:
                cf.write("%d,%d,%s,%d,%d,%d,%d,%d\n"
                         % (c["tx"], c["round"], c["archive_id"],
                            c["original_tx_first_frame"],
                            c["original_commit_frame"],
                            c["new_tx_first_frame"], c["new_commit_frame"],
                            c["db_size_pages"]))
        with open(mapping_csv_path, "rb") as cf:
            os.fsync(cf.fileno())

    return {
        "result": "ok",
        "page_size": ps,
        "frame_size": frame_size,
        "main_db": {"sha256_expected": expected,
                    "sha256_at_last_commit_round1": digest},
        "rounds": rounds,
        "counts": summary,
        "compacted": {"size_bytes": os.path.getsize(dst_wal_path),
                      "sha256": dst_hash.hexdigest()},
        "first_round_last_commit": commits[len(m1["commits"]) - 1],
        "last_commit": commits[-1],
        "disk": {"peak_temp_bytes": 0},
    }
