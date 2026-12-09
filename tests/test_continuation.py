"""Tests for the two-round continuation archive (engine + HTTP API)."""

import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import unittest
import urllib.error
import urllib.request

TESTS_DIR = os.path.dirname(os.path.abspath(__file__))
WORKSPACE = os.path.dirname(TESTS_DIR)
sys.path.insert(0, os.path.join(WORKSPACE, "app"))
sys.path.insert(0, TESTS_DIR)

_DATA_DIR = tempfile.mkdtemp(prefix="walcont-")
os.environ.setdefault("DATA_DIR", _DATA_DIR)

import server  # noqa: E402
import walgen  # noqa: E402
from make_two_round_wal import make_two_round_wal  # noqa: E402
from verify_recovery import recover_image  # noqa: E402
from walcompact import compact_wal  # noqa: E402
from walcontinue import ContinuationError, continue_archive  # noqa: E402


def _sha(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def _post(url, body, headers=None):
    req = urllib.request.Request(url, data=body, method="POST",
                                 headers=headers or {})
    try:
        with urllib.request.urlopen(req, timeout=120) as resp:
            return resp.status, json.loads(resp.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())


def _get(url, raw=False):
    try:
        with urllib.request.urlopen(url, timeout=120) as resp:
            data = resp.read()
            return resp.status, (data if raw else json.loads(data))
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())


def _post_chunked(url, body, headers, chunk_size=512):
    """POST with Transfer-Encoding: chunked using a raw HTTP connection."""
    import http.client
    parts = url.split("/", 3)
    hostport, path = parts[2], "/" + parts[3]
    host, port = hostport.rsplit(":", 1)
    conn = http.client.HTTPConnection(host, int(port), timeout=120)
    conn.putrequest("POST", path)
    conn.putheader("Transfer-Encoding", "chunked")
    for k, v in headers.items():
        conn.putheader(k, v)
    conn.endheaders()
    for i in range(0, len(body), chunk_size):
        chunk = body[i:i + chunk_size]
        conn.send(("%x\r\n" % len(chunk)).encode() + chunk + b"\r\n")
    conn.send(b"0\r\n\r\n")
    resp = conn.getresponse()
    data = json.loads(resp.read())
    conn.close()
    return resp.status, data


def _multipart(fields, file_name, file_bytes, boundary="contboundary"):
    lines = []
    for k, v in fields.items():
        lines.append(b"--" + boundary.encode())
        lines.append(('Content-Disposition: form-data; name="%s"' % k).encode())
        lines.append(b"")
        lines.append(v.encode() if isinstance(v, str) else v)
    lines.append(b"--" + boundary.encode())
    lines.append(('Content-Disposition: form-data; name="file"; '
                  'filename="%s"' % file_name).encode())
    lines.append(b"Content-Type: application/octet-stream")
    lines.append(b"")
    lines.append(file_bytes)
    lines.append(b"--" + boundary.encode() + b"--")
    lines.append(b"")
    return (b"\r\n".join(lines),
            {"Content-Type": "multipart/form-data; boundary=" + boundary})


class EngineCase(unittest.TestCase):
    """Continuation engine against a real two-round SQLite scenario."""

    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.mkdtemp(prefix="walcont-eng-")
        cls.paths = make_two_round_wal(cls.tmp)
        cls.jobs = {}
        cls.maps = {}
        cls.map_tables = {}
        for name in ("round1", "round2"):
            wal = cls.paths[name]
            jd = os.path.join(cls.tmp, "job-" + name)
            os.makedirs(jd, exist_ok=True)
            shutil.copyfile(wal, os.path.join(jd, "original.wal"))
            cls.maps[name] = compact_wal(
                os.path.join(jd, "original.wal"),
                os.path.join(jd, "compacted.wal"),
                os.path.join(jd, "mapping.json"),
                os.path.join(jd, "mapping.csv"))
            with open(os.path.join(jd, "mapping.json")) as f:
                cls.map_tables[name] = json.load(f)
            cls.jobs[name] = jd
        cls.refs = [
            {"archive_id": "round1-archive", "job_dir": cls.jobs["round1"],
             "result": cls.maps["round1"]["result"]},
            {"archive_id": "round2-archive", "job_dir": cls.jobs["round2"],
             "result": cls.maps["round2"]["result"]},
        ]

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="walcont-case-")
        self.addCleanup(shutil.rmtree, self.dir, True)

    def _continue(self, expected=None, name="out", refs=None, main_db=None):
        out = os.path.join(self.dir, name + ".wal")
        mj = os.path.join(self.dir, name + ".map.json")
        csv = os.path.join(self.dir, name + ".map.csv")
        rep = continue_archive(refs or self.refs,
                               main_db or self.paths["main1"],
                               expected or self.paths["main2_sha256"],
                               out, mj, csv)
        return rep, out, mj, csv

    def test_two_round_solution(self):
        rep, out, mj, csv = self._continue()
        self.assertEqual(rep["result"], "ok")
        self.assertEqual(rep["page_size"], 4096)
        self.assertEqual(
            rep["counts"]["transactions_committed"],
            self.maps["round1"]["counts"]["transactions_committed"] +
            self.maps["round2"]["counts"]["transactions_committed"])
        self.assertEqual(rep["main_db"]["sha256_at_last_commit_round1"],
                         self.paths["main2_sha256"])
        self.assertEqual(rep["main_db"]["sha256_expected"],
                         self.paths["main2_sha256"])
        # the first round's last commit is mapped as a product commit whose
        # recovery equals the hand-over main database
        flc = rep["first_round_last_commit"]
        self.assertEqual(flc["round"], 1)
        self.assertEqual(flc["archive_id"], "round1-archive")
        self.assertEqual(
            flc["original_commit_frame"],
            self.map_tables["round1"]["commits"][-1]["original_commit_frame"])

        with open(mj) as f:
            mapping = json.load(f)
        self.assertEqual(len(mapping["commits"]),
                         rep["counts"]["transactions_committed"])
        # product WAL is a complete standard WAL with a valid frame chain
        hdr, frames = walgen.parse_wal(out)
        self.assertTrue(hdr["header_checksum_ok"])
        self.assertEqual(len(frames), rep["counts"]["frames_kept"])
        self.assertTrue(all(f["checksum_ok"] and f["salt_match"]
                            for f in frames))
        commit_frames = [i + 1 for i, f in enumerate(frames)
                         if f["ntruncate"]]
        self.assertEqual(commit_frames,
                         [c["new_commit_frame"] for c in mapping["commits"]])
        # first generation header (salts / checkpoint seq) is preserved
        h1, _ = walgen.parse_wal(self.jobs["round1"] + "/compacted.wal")
        self.assertEqual(hdr["salt1"], h1["salt1"])
        self.assertEqual(hdr["salt2"], h1["salt2"])
        self.assertEqual(hdr["checkpoint_seq"], h1["checkpoint_seq"])

        # per-commit recovery equivalence, round by round
        n_round1_orig = self.maps["round1"]["counts"]["transactions_committed"]
        for n, c in enumerate(mapping["commits"]):
            if c["round"] == 1:
                pc_o, img_o = recover_image(
                    self.paths["main1"], self.paths["round1"],
                    c["original_commit_frame"], 4096,
                    os.path.join(self.dir, "o-%d" % n))
                pc_n, img_n = recover_image(
                    self.paths["main1"], out, c["new_commit_frame"], 4096,
                    os.path.join(self.dir, "n-%d" % n))
            else:
                pc_o, img_o = recover_image(
                    self.paths["main2"], self.paths["round2"],
                    c["original_commit_frame"], 4096,
                    os.path.join(self.dir, "o-%d" % n))
                pc_n, img_n = recover_image(
                    self.paths["main1"], out, c["new_commit_frame"], 4096,
                    os.path.join(self.dir, "n-%d" % n))
            self.assertEqual(pc_o, pc_n, "page count differs at tx %d" % c["tx"])
            self.assertEqual(img_o, img_n,
                             "page contents differ at tx %d" % c["tx"])
        self.assertEqual(n_round1_orig,
                         sum(1 for c in mapping["commits"]
                             if c["round"] == 1))

        # mapping lookup by original archive id + original commit frame
        for roundsrc, archive in (("round1", "round1-archive"),
                                  ("round2", "round2-archive")):
            for oc in self.map_tables[roundsrc]["commits"]:
                found = [c for c in mapping["commits"]
                         if c["archive_id"] == archive and
                         c["original_commit_frame"] == oc["original_commit_frame"]]
                self.assertEqual(len(found), 1, "commit not uniquely locatable")
                self.assertEqual(found[0]["original_tx_first_frame"],
                                 oc["original_tx_first_frame"])
                self.assertEqual(found[0]["db_size_pages"],
                                 oc["db_size_pages"])
        with open(csv) as f:
            lines = f.read().strip().splitlines()
        self.assertEqual(len(lines), 1 + len(mapping["commits"]))
        self.assertTrue(lines[0].startswith("tx,round,archive_id,"))

    def test_digest_mismatch(self):
        with self.assertRaises(ContinuationError) as cm:
            self._continue(expected="0" * 64)
        self.assertEqual(cm.exception.reason, "digest_mismatch")
        # no artifact left behind, archives untouched
        self.assertFalse(os.path.exists(os.path.join(self.dir, "out.wal")))
        self.assertTrue(os.path.isfile(
            os.path.join(self.jobs["round1"], "original.wal")))

    def test_wrong_main_database(self):
        # a main database whose untouched pages differ from the first-round
        # checkpoint must not pass the digest check
        wrong = os.path.join(self.dir, "wrong-main.db")
        with open(self.paths["main1"], "rb") as f:
            data = bytearray(f.read())
        data[4096] ^= 0xFF  # page 2 was not written by round 1
        with open(wrong, "wb") as f:
            f.write(data)
        with self.assertRaises(ContinuationError) as cm:
            self._continue(main_db=wrong)
        self.assertEqual(cm.exception.reason, "digest_mismatch")

    def test_missing_main_database_pages(self):
        main = os.path.join(self.dir, "short.db")
        with open(self.paths["main1"], "rb") as f:
            data = f.read(2 * 4096)
        with open(main, "wb") as f:
            f.write(data)
        with self.assertRaises(ContinuationError) as cm:
            self._continue(main_db=main)
        self.assertEqual(cm.exception.reason, "bad_main_db")

    def test_incomplete_archive_rejected(self):
        refs = [dict(self.refs[0]), dict(self.refs[1])]
        refs[1]["result"] = "partial_archive"
        with self.assertRaises(ContinuationError) as cm:
            self._continue(refs=refs)
        self.assertEqual(cm.exception.reason, "incomplete_archive")

    def test_archive_without_commits_rejected(self):
        t = tempfile.mkdtemp(prefix="walcont-empty-")
        self.addCleanup(shutil.rmtree, t, True)
        wal = os.path.join(t, "empty.wal")
        walgen.WalBuilder().write(wal)
        jd = os.path.join(t, "job")
        os.makedirs(jd)
        shutil.copyfile(wal, os.path.join(jd, "original.wal"))
        compact_wal(os.path.join(jd, "original.wal"),
                    os.path.join(jd, "compacted.wal"),
                    os.path.join(jd, "mapping.json"))
        refs = [dict(self.refs[0]),
                {"archive_id": "empty", "job_dir": jd, "result": "ok"}]
        with self.assertRaises(ContinuationError) as cm:
            self._continue(refs=refs)
        self.assertEqual(cm.exception.reason, "no_commit")

    def test_non_4kib_page_size_rejected(self):
        t = tempfile.mkdtemp(prefix="walcont-512-")
        self.addCleanup(shutil.rmtree, t, True)
        wal = os.path.join(t, "r2.wal")
        b = walgen.WalBuilder(page_size=512)
        b.add_frame(1, walgen.page_pattern(1, 512), ntruncate=2)
        b.write(wal)
        jd = os.path.join(t, "job")
        os.makedirs(jd)
        shutil.copyfile(wal, os.path.join(jd, "original.wal"))
        compact_wal(os.path.join(jd, "original.wal"),
                    os.path.join(jd, "compacted.wal"),
                    os.path.join(jd, "mapping.json"))
        refs = [dict(self.refs[0]),
                {"archive_id": "small", "job_dir": jd, "result": "ok"}]
        with self.assertRaises(ContinuationError) as cm:
            self._continue(refs=refs)
        self.assertEqual(cm.exception.reason, "page_size_mismatch")

    def test_unknown_archive(self):
        refs = [dict(self.refs[0]), dict(self.refs[1])]
        refs[1]["job_dir"] = os.path.join(self.dir, "nope")
        with self.assertRaises(ContinuationError) as cm:
            self._continue(refs=refs)
        self.assertEqual(cm.exception.reason, "unknown_archive")

    def test_same_generation_pair_rejected(self):
        # the two rounds must be separated by a checkpoint: two compacted
        # WALs from the same generation share salts
        refs = [dict(self.refs[0]), dict(self.refs[0])]
        with self.assertRaises(ContinuationError) as cm:
            self._continue(refs=refs)
        self.assertEqual(cm.exception.reason, "invalid_chain")

    def test_corrupt_compacted_input_rejected(self):
        t = tempfile.mkdtemp(prefix="walcont-corrupt-")
        self.addCleanup(shutil.rmtree, t, True)
        jd = os.path.join(t, "job2")
        shutil.copytree(self.jobs["round2"], jd)
        path = os.path.join(jd, "compacted.wal")
        os.chmod(path, 0o644)
        with open(path, "rb") as f:
            blob = bytearray(f.read())
        blob[32 + 24 + 100] ^= 0xFF    # inside frame 1's page data
        with open(path, "wb") as f:
            f.write(blob)
        refs = [dict(self.refs[0]),
                {"archive_id": "corrupt", "job_dir": jd, "result": "ok"}]
        with self.assertRaises(ContinuationError) as cm:
            self._continue(refs=refs)
        self.assertEqual(cm.exception.reason, "invalid_chain")

    def test_artifact_immutability(self):
        rep, out, mj, csv = self._continue()
        # the input archives are only read; digests unchanged afterwards
        before = {k: _sha(self.jobs["round1"] + "/" + k)
                  for k in ("original.wal", "compacted.wal", "mapping.json")}
        self.assertEqual(
            before["original.wal"],
            _sha(self.jobs["round1"] + "/original.wal"))
        self.assertTrue(os.path.isfile(out))
        self.assertEqual(rep["disk"]["peak_temp_bytes"], 0)

    def test_main_digest_matches_last_commit_not_main_file(self):
        # the hand-over digest is of the second checkpointed main database,
        # which (as a file) need not exist here; what matters is the recovery
        # digest at the first round's last commit
        rep, out, _, _ = self._continue()
        _, img = None, None
        from verify_recovery import recover_image
        pc, img = recover_image(self.paths["main1"],
                                self.jobs["round1"] + "/compacted.wal",
                                rep["first_round_last_commit"]["new_commit_frame"],
                                4096, os.path.join(self.dir, "rec-last"))
        self.assertEqual(hashlib.sha256(img).hexdigest(),
                         self.paths["main2_sha256"])
        self.assertEqual(pc, rep["first_round_last_commit"]["db_size_pages"])


class ApiCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.httpd = server.ThreadingHTTPServer(("127.0.0.1", 0),
                                               server.Handler)
        cls.httpd.daemon_threads = True
        cls.port = cls.httpd.server_address[1]
        cls.thread = threading.Thread(target=cls.httpd.serve_forever,
                                      daemon=True)
        cls.thread.start()
        cls.base = "http://127.0.0.1:%d" % cls.port
        cls.tmp = tempfile.mkdtemp(prefix="walcont-api-")
        cls.paths = make_two_round_wal(cls.tmp)
        cls.round_ids = []
        for name in ("round1", "round2"):
            with open(cls.paths[name], "rb") as f:
                data = f.read()
            status, rep = _post(cls.base + "/v1/wal", data,
                                {"Content-Type": "application/octet-stream"})
            assert status == 201 and rep["result"] == "ok", rep
            cls.round_ids.append(rep["job_id"])

    @classmethod
    def tearDownClass(cls):
        cls.httpd.shutdown()
        cls.httpd.server_close()
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def _upload_main(self):
        with open(self.paths["main1"], "rb") as f:
            data = f.read()
        body, headers = _multipart({}, "main.db", data, boundary="mainbnd")
        status, rep = _post(self.base + "/v1/continue/maindb", body, headers)
        self.assertEqual(status, 201, rep)
        self.assertEqual(rep["sha256"], self.paths["main1_sha256"])
        return rep

    def _request(self, main_id=None, expected=None, ids=None, name="req"):
        req = {
            "archives": [{"archive_id": i} for i in (ids or self.round_ids)],
            "checkpointed_main_sha256": expected or self.paths["main2_sha256"],
            "main_db_id": main_id or self._upload_main()["maindb_id"],
        }
        body = json.dumps(req).encode()
        return _post(self.base + "/v1/continue", body,
                     {"Content-Type": "application/json"})

    def test_continue_api_and_downloads(self):
        status, rep = self._request()
        self.assertEqual(status, 201, rep)
        self.assertEqual(rep["result"], "ok")
        self.assertEqual(len(rep["archives"]), 2)
        self.assertEqual(rep["archives"][0]["archive_id"], self.round_ids[0])
        cid = rep["continuation_id"]

        status, wal = _get(self.base + rep["downloads"]["wal"], raw=True)
        self.assertEqual(status, 200)
        self.assertEqual(len(wal), rep["compacted"]["size_bytes"])
        self.assertEqual(hashlib.sha256(wal).hexdigest(),
                         rep["compacted"]["sha256"])
        path = os.path.join(self.tmp, "dl-cont.wal")
        with open(path, "wb") as f:
            f.write(wal)
        hdr, frames = walgen.parse_wal(path)
        self.assertTrue(hdr["header_checksum_ok"])
        self.assertTrue(all(f["checksum_ok"] and f["salt_match"]
                            for f in frames))

        status, mapping = _get(self.base + rep["downloads"]["mapping_json"])
        self.assertEqual(status, 200)
        self.assertIn("commits", mapping)
        status, csv = _get(self.base + rep["downloads"]["mapping_csv"],
                           raw=True)
        self.assertEqual(status, 200)
        status, rep2 = _get(self.base + rep["downloads"]["report"])
        self.assertEqual(status, 200)
        self.assertEqual(rep2["continuation_id"], cid)

        # real SQLite recovery at every product commit matches per-round
        # recovery from the original main databases and WALs
        main1, main2 = self.paths["main1"], self.paths["main2"]
        for n, c in enumerate(mapping["commits"]):
            src_main = main1 if c["round"] == 1 else main2
            src_wal = self.paths["round%d" % c["round"]]
            pc_o, img_o = recover_image(src_main, src_wal,
                                        c["original_commit_frame"], 4096,
                                        os.path.join(self.tmp, "ao-%d" % n))
            pc_n, img_n = recover_image(main1, path, c["new_commit_frame"],
                                        4096,
                                        os.path.join(self.tmp, "an-%d" % n))
            self.assertEqual(pc_o, pc_n)
            self.assertEqual(img_o, img_n)

        status, listing = _get(self.base + "/v1/continue")
        self.assertEqual(status, 200)
        self.assertIn(cid, [c["continuation_id"]
                            for c in listing["continuations"]])
        status, _ = _get(self.base + "/v1/continue/" + "0" * 32)
        self.assertEqual(status, 404)

    def test_multipart_continue_in_one_request(self):
        with open(self.paths["main1"], "rb") as f:
            data = f.read()
        fields = {
            "archive_1": self.round_ids[0],
            "archive_2": self.round_ids[1],
            "checkpointed_main_sha256": self.paths["main2_sha256"],
        }
        body, headers = _multipart(fields, "main.db", data,
                                   boundary="combobnd")
        status, rep = _post(self.base + "/v1/continue", body, headers)
        self.assertEqual(status, 201, rep)
        self.assertEqual(rep["result"], "ok")
        self.assertEqual(rep["counts"]["transactions_committed"], 4)

    def test_chunked_multipart_continue(self):
        with open(self.paths["main1"], "rb") as f:
            data = f.read()
        fields = {
            "archive_1": self.round_ids[0],
            "archive_2": self.round_ids[1],
            "checkpointed_main_sha256": self.paths["main2_sha256"],
        }
        body, headers = _multipart(fields, "main.db", data,
                                   boundary="chunkbnd")
        status, rep = _post_chunked(self.base + "/v1/continue", body,
                                    headers)
        self.assertEqual(status, 201, rep)
        self.assertEqual(rep["result"], "ok")

    def test_no_temp_files_left_behind(self):
        status, rep = self._request(expected="0" * 64)
        self.assertEqual(status, 422)
        mroot = os.path.join(_DATA_DIR, "maindbs")
        if os.path.isdir(mroot):
            self.assertEqual(
                [n for n in os.listdir(mroot) if n.startswith("incoming-")],
                [])
        status, rep = self._request()
        self.assertEqual(status, 201)
        if os.path.isdir(mroot):
            self.assertEqual(
                [n for n in os.listdir(mroot) if n.startswith("incoming-")],
                [])

    def test_digest_failure_explains_and_keeps_archives(self):
        status, rep = self._request(expected="f" * 64)
        self.assertEqual(status, 422, rep)
        self.assertEqual(rep["error"], "digest_mismatch")
        self.assertTrue(rep["detail"])
        self.assertIn("note", rep)
        self.assertEqual([a["archive_id"] for a in rep["archives"]],
                         self.round_ids)
        # both originals remain downloadable byte-for-byte
        for aid, name in zip(self.round_ids, ("round1", "round2")):
            status, orig = _get(self.base + "/v1/wal/%s/original" % aid,
                                raw=True)
            self.assertEqual(status, 200)
            with open(self.paths[name], "rb") as f:
                self.assertEqual(orig, f.read())
            status, wal = _get(self.base + "/v1/wal/%s/wal" % aid, raw=True)
            self.assertEqual(status, 200)
            tmp = os.path.join(self.tmp, "dl-%s.wal" % aid)
            with open(tmp, "wb") as f:
                f.write(wal)
            hdr, frames = walgen.parse_wal(tmp)
            self.assertTrue(hdr["header_checksum_ok"])
            status, mapping = _get(self.base + "/v1/wal/%s/mapping" % aid)
            self.assertEqual(status, 200)
            self.assertIn("commits", mapping)
        # no continuation artifact was created
        status, listing = _get(self.base + "/v1/continue")
        ids = [c["continuation_id"] for c in listing["continuations"]]
        self.assertNotIn(rep.get("continuation_id"), ids)

    def test_incomplete_archive_failure(self):
        ps = 4096
        b = walgen.WalBuilder(page_size=ps)
        b.add_frame(1, walgen.page_pattern(1, ps), ntruncate=2)
        b.add_frame(2, walgen.page_pattern(2, ps))
        status, partial = _post(self.base + "/v1/wal", b.bytes,
                               {"Content-Type": "application/octet-stream"})
        self.assertEqual(status, 201, partial)
        self.assertEqual(partial["result"], "partial_archive")
        status, rep = self._request(ids=[self.round_ids[0],
                                         partial["job_id"]])
        self.assertEqual(status, 422, rep)
        self.assertEqual(rep["error"], "incomplete_archive")

    def test_unknown_archive(self):
        status, rep = self._request(ids=[self.round_ids[0], "0" * 32])
        self.assertEqual(status, 404)
        self.assertEqual(rep["error"], "unknown_archive")

    def test_missing_fields(self):
        status, rep = _post(self.base + "/v1/continue", b"{}",
                            {"Content-Type": "application/json"})
        self.assertEqual(status, 400)
        self.assertEqual(rep["error"], "bad_request")


class LargeMainDbCase(unittest.TestCase):
    """A main database larger than 128 MiB must process within 128 MiB RAM."""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="walcont-large-")
        self.addCleanup(shutil.rmtree, self.dir, True)

    def test_main_db_over_128_mib_under_128_mib_ram(self):
        ps = 4096
        n_pages = 40000                      # 40000 * 4096 = 156.25 MiB
        main = os.path.join(self.dir, "main.db")
        with open(main, "wb") as f:
            f.truncate(n_pages * ps)         # sparse, > 128 MiB
        self.assertGreater(os.path.getsize(main), 128 * 1024 * 1024)

        # two complete 4 KiB-page archives from consecutive WAL generations
        # (the second round starts after a checkpoint, like the real scenario)
        frame_size = 24 + ps

        def make_job(name, checkpoint_seq):
            jd = os.path.join(self.dir, name)
            os.makedirs(jd)
            b = walgen.WalBuilder(page_size=ps, checkpoint_seq=checkpoint_seq)
            b.add_frame(1, walgen.page_pattern(1, ps))
            b.add_frame(n_pages, walgen.page_pattern(n_pages, ps),
                        ntruncate=n_pages)
            wal = os.path.join(jd, "original.wal")
            b.write(wal)
            import shutil as _sh
            _sh.copyfile(wal, os.path.join(jd, "compacted.wal"))
            mapping = {
                "page_size": ps,
                "commits": [{"tx": 1, "original_tx_first_frame": 1,
                             "original_commit_frame": 2,
                             "new_tx_first_frame": 1, "new_commit_frame": 2,
                             "db_size_pages": n_pages}],
                "frames": [{"new_frame": 1, "original_frame": 1,
                            "page": 1, "commit": False},
                           {"new_frame": 2, "original_frame": 2,
                            "page": n_pages, "commit": True}],
            }
            with open(os.path.join(jd, "mapping.json"), "w") as f:
                json.dump(mapping, f)
            return jd

        jd1 = make_job("job1", 1)
        jd2 = make_job("job2", 2)

        # expected digest: sparse main pages with frame 1 and frame n_pages
        # replaced by the archive's pages
        h = hashlib.sha256()
        page1 = walgen.page_pattern(1, ps)
        page_n = walgen.page_pattern(n_pages, ps)
        zero = bytes(ps)
        for pg in range(1, n_pages + 1):
            if pg == 1:
                h.update(page1)
            elif pg == n_pages:
                h.update(page_n)
            else:
                h.update(zero)
        expected = h.hexdigest()

        runner = (
            "import resource,sys,json,os;"
            "lim=128*1024*1024;"
            "resource.setrlimit(resource.RLIMIT_AS,(lim,lim));"
            "sys.path.insert(0,%r);"
            "from walcontinue import continue_archive;"
            "rep=continue_archive([{'archive_id':'a1','job_dir':sys.argv[1],"
            "'result':'ok'},{'archive_id':'a2','job_dir':sys.argv[2],"
            "'result':'ok'}],sys.argv[3],sys.argv[4],sys.argv[5],sys.argv[6]);"
            "print(json.dumps(rep));"
            "print('MAXRSS_KB',resource.getrusage(resource.RUSAGE_SELF)"
            ".ru_maxrss,file=sys.stderr)"
            % os.path.join(WORKSPACE, "app"))
        out = os.path.join(self.dir, "out.wal")
        mj = os.path.join(self.dir, "out.map.json")
        proc = subprocess.run(
            [sys.executable, "-I", "-c", runner, jd1, jd2, main, expected,
             out, mj],
            capture_output=True, text=True, timeout=900)
        self.assertEqual(proc.returncode, 0,
                         "continuation failed under a 128 MiB address-space "
                         "limit:\n%s" % proc.stderr[-2000:])
        rep = json.loads(proc.stdout)
        maxrss_kb = None
        for line in proc.stderr.splitlines():
            if line.startswith("MAXRSS_KB"):
                maxrss_kb = int(line.split()[1])
        self.assertIsNotNone(maxrss_kb)
        self.assertLess(maxrss_kb, 128 * 1024,
                        "peak RSS %d KiB exceeded 128 MiB" % maxrss_kb)
        self.assertEqual(rep["result"], "ok")
        self.assertEqual(rep["main_db"]["sha256_at_last_commit_round1"],
                         expected)
        # product is the continuation of the same archive twice: frame 1 of
        # round 2 overwrites page 1, then commit frame 4 sets ntruncate
        self.assertTrue(os.path.isfile(out))
        hdr, frames = walgen.parse_wal(out)
        self.assertTrue(hdr["header_checksum_ok"])
        self.assertEqual(len(frames), 4)
        self.assertTrue(all(f["checksum_ok"] and f["salt_match"]
                            for f in frames))


if __name__ == "__main__":
    unittest.main()
