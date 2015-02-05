#!/usr/bin/env python3
"""Parity and regression tests for ./hindex (C) and ./hindex.py (Python)."""

import os
import subprocess
import tempfile
import unittest

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
HINDEX_C = os.path.join(REPO_ROOT, "hindex")
HINDEX_PY = os.path.join(REPO_ROOT, "hindex.py")
BOTH = (HINDEX_C, HINDEX_PY)


def run(exe, *args):
    return subprocess.run([exe, *args], capture_output=True)


class HindexParityTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.d = self.tmp.name

    def tearDown(self):
        self.tmp.cleanup()

    def write(self, name, data):
        path = os.path.join(self.d, name)
        mode = "wb" if isinstance(data, bytes) else "w"
        with open(path, mode) as fp:
            fp.write(data)
        return path

    def make_sample(self, name="sample.txt", nlines=200):
        lines = [f"Line {i:06d} payload-{i % 7}\n" for i in range(1, nlines + 1)]
        return self.write(name, "".join(lines))

    def test_build_and_index_parity(self):
        src = self.make_sample(nlines=500)
        idx_c = os.path.join(self.d, "c.hindex")
        idx_p = os.path.join(self.d, "p.hindex")
        r_c = run(HINDEX_C, "-b", "-C", "500", "-P", "15", "-q", "-i", idx_c, src)
        r_p = run(HINDEX_PY, "-b", "-C", "500", "-P", "15", "-q", "-i", idx_p, src)
        self.assertEqual(r_c.returncode, 0, r_c.stderr)
        self.assertEqual(r_p.returncode, 0, r_p.stderr)
        with open(idx_c, "rb") as fc, open(idx_p, "rb") as fp:
            lc = fc.read().splitlines()
            lp = fp.read().splitlines()
        self.assertEqual(lc[0], lp[0])
        self.assertEqual(lc[2:], lp[2:])
        hc = lc[1].split()
        hp = lp[1].split()
        self.assertEqual(hc[1:], hp[1:])
        self.assertAlmostEqual(float(hc[0]), float(hp[0]), places=5)

    def test_line_number_search_parity(self):
        src = self.make_sample(nlines=500)
        for exe in BOTH:
            idx = os.path.join(self.d, os.path.basename(exe) + ".hindex")
            r = run(exe, "-b", "-C", "300", "-q", "-i", idx, src)
            self.assertEqual(r.returncode, 0, r.stderr)

        cases = [
            ("-S", "1", "-E", "10"),
            ("-S", "250", "-E", "265"),
            ("-S", "495", "-E", "999"),
            ("-S", "120", "-N", "7"),
            ("-S", "100", "-E", "200", "-N", "5"),
            ("-S", "50", "-E", "60", "-n"),
            ("-S", "10", "-E", "5"),
            ("-N", "0"),
        ]
        for case in cases:
            outs = []
            for exe in BOTH:
                idx = os.path.join(self.d, os.path.basename(exe) + ".hindex")
                r = run(exe, "-q", "-i", idx, *case, src)
                self.assertEqual(r.returncode, 0, (exe, case, r.stderr))
                outs.append(r.stdout)
            self.assertEqual(outs[0], outs[1], f"stdout mismatch for {case}")

    def test_output_file_and_dash(self):
        src = self.make_sample(nlines=50)
        for exe in BOTH:
            idx = os.path.join(self.d, os.path.basename(exe) + ".out.hindex")
            out_path = os.path.join(self.d, os.path.basename(exe) + ".out")
            r_file = run(exe, "-q", "-i", idx, "-S", "5", "-E", "10", "-o", out_path, src)
            r_dash = run(exe, "-q", "-i", idx, "-S", "5", "-E", "10", "-o", "-", src)
            self.assertEqual(r_file.returncode, 0, r_file.stderr)
            self.assertEqual(r_dash.returncode, 0, r_dash.stderr)
            with open(out_path, "rb") as fp:
                self.assertEqual(fp.read(), r_dash.stdout)

    def test_content_search_parity(self):
        src = self.make_sample(nlines=500)
        for exe in BOTH:
            idx = os.path.join(self.d, os.path.basename(exe) + ".p.hindex")
            r = run(exe, "-b", "-C", "300", "-P", "20", "-q", "-i", idx, src)
            self.assertEqual(r.returncode, 0, r.stderr)

        cases = [
            ("-G", "Line 000100", "-L", "Line 000110"),
            ("-G", "Line 000490"),
            ("-L", "Line 000015"),
            ("-G", "Line 000200", "-L", "Line 000200"),
            ("-G", "Line 000300", "-L", "Line 000100"),
        ]
        for case in cases:
            outs = []
            for exe in BOTH:
                idx = os.path.join(self.d, os.path.basename(exe) + ".p.hindex")
                r = run(exe, "-q", "-i", idx, *case, src)
                self.assertEqual(r.returncode, 0, (exe, case, r.stderr))
                outs.append(r.stdout)
            self.assertEqual(outs[0], outs[1], f"content mismatch for {case}")

    def test_empty_file_and_no_trailing_newline(self):
        empty = self.write("empty.txt", "")
        nonl = self.write("nonl.txt", "alpha\nbeta")
        for exe in BOTH:
            for src, expected in ((empty, b""), (nonl, b"alpha\nbeta")):
                idx = src + "." + os.path.basename(exe) + ".hindex"
                r = run(exe, "-q", "-i", idx, src)
                self.assertEqual(r.returncode, 0, (exe, src, r.stderr))
                self.assertEqual(r.stdout, expected)

    def test_unsorted_exit_code(self):
        src = self.write("unsorted.txt", "b\na\n")
        for exe in BOTH:
            r = run(exe, "-b", "-P", "10", "-D", self.d, "-q", src)
            self.assertEqual(r.returncode, 1, (exe, r.stderr))

    def test_tab_sort_order_parity(self):
        src = self.write("tab.txt", "foo\nfoo\tbar\n")
        rcs = []
        for exe in BOTH:
            idx = os.path.join(self.d, os.path.basename(exe) + ".tab.hindex")
            r = run(exe, "-b", "-f", "-P", "10", "-q", "-i", idx, src)
            rcs.append(r.returncode)
        self.assertEqual(rcs[0], rcs[1], f"C/Py tab sort mismatch: {rcs}")

    def test_refresh_preserves_snaplen_and_chunk_size(self):
        src = self.write("grow.txt", "aaa\nbbb\nccc\n")
        for exe in BOTH:
            idx = os.path.join(self.d, os.path.basename(exe) + ".grow.hindex")
            r = run(exe, "-b", "-P", "3", "-C", "4", "-q", "-i", idx, src)
            self.assertEqual(r.returncode, 0, r.stderr)
            with open(src, "a") as fp:
                fp.write("ddd\neee\n")
            r = run(exe, "-G", "ddd", "-q", "-i", idx, src)
            self.assertEqual(r.returncode, 0, (exe, r.stderr))
            self.assertEqual(r.stdout, b"ddd\neee\n")
            r_list = run(exe, "-l", "-i", idx, src)
            self.assertEqual(r_list.returncode, 0, (exe, r_list.stderr))
            with open(src, "w") as fp:
                fp.write("aaa\nbbb\nccc\n")

    def test_less_than_requires_snaplen(self):
        src = self.make_sample(nlines=50)
        for exe in BOTH:
            idx = os.path.join(self.d, os.path.basename(exe) + ".nosnap.hindex")
            r = run(exe, "-b", "-C", "100", "-q", "-i", idx, src)
            self.assertEqual(r.returncode, 0, r.stderr)
            r = run(exe, "-L", "Line 000010", "-q", "-i", idx, src)
            self.assertNotEqual(r.returncode, 0, (exe, "expected error for -L without -P"))

    def test_snaplen_zero_rejected_both(self):
        src = self.make_sample(nlines=10)
        for exe in BOTH:
            r = run(exe, "-b", "-P", "0", "-D", self.d, "-q", src)
            self.assertEqual(r.returncode, 1, (exe, r.returncode, r.stderr))

    def test_truncated_index_no_traceback(self):
        src = self.make_sample(nlines=10)
        idx = self.write("bad.hindex", os.path.realpath(src) + "\n")
        for exe in BOTH:
            r = run(exe, "-l", "-i", idx, src)
            self.assertEqual(r.returncode, 1, (exe, r.returncode, r.stderr))
            self.assertNotIn(b"Traceback", r.stderr)

    def test_dry_run_multiple_files_and_delete(self):
        f1 = self.make_sample("m1.txt", 20)
        f2 = self.make_sample("m2.txt", 20)
        for exe in BOTH:
            r = run(exe, "-d", "-b", "-D", self.d, f1, f2)
            self.assertEqual(r.returncode, 0, (exe, r.stderr))
            self.assertEqual(r.stderr.count(b"Would create index"), 2, (exe, r.stderr))

        for exe in BOTH:
            r = run(exe, "-b", "-D", self.d, "-q", f1)
            self.assertEqual(r.returncode, 0, r.stderr)
            r_x = run(exe, "-x", "-D", self.d, "-q", f1)
            self.assertEqual(r_x.returncode, 0, r_x.stderr)

    def test_missing_index_dir_message(self):
        src = self.make_sample(nlines=5)
        bad_dir = "/nonexistent_hindex_test_dir"
        for exe in BOTH:
            r = run(exe, "-D", bad_dir, src)
            self.assertEqual(r.returncode, 1)
            self.assertIn(bad_dir.encode(), r.stderr)

    def test_equal_size_edit_and_replacement(self):
        for exe in BOTH:
            for replace in [False, True]:
                src = self.write("data", b"aaa\nbbb\nccc\n")
                original = os.stat(src)
                args = ["-q", "-i", src + ".idx"]
                r = run(exe, *args, "-f", "-b", "-C", "4", "-P", "2", src)
                self.assertEqual(r.returncode, 0, r.stderr)
                if not replace:
                    # Ensure ctime changes even on a fast machine.
                    import time
                    time.sleep(0.02)
                new = self.write("new" if replace else "data", b"a\nb\nccccccc\n")
                os.utime(new, ns=(original.st_atime_ns, original.st_mtime_ns))
                if replace:
                    os.replace(new, src)
                r = run(exe, *args, "-S", "3", src)
                self.assertEqual(r.stdout, b"ccccccc\n", r.stderr)
                with open(src + ".idx", "rb") as fp:
                    self.assertEqual(fp.readlines()[1].split()[3:5], [b"4", b"2"])

    def test_failed_write_keeps_previous_index(self):
        import resource
        import signal

        def limit_write():
            signal.signal(signal.SIGXFSZ, signal.SIG_IGN)
            resource.setrlimit(resource.RLIMIT_FSIZE, (64, 64))

        src = self.make_sample()
        idx = src + ".idx"
        for exe in BOTH:
            cmd = [exe, "-q", "-f", "-b", "-i", idx, src]
            self.assertEqual(run(*cmd).returncode, 0)
            before = os.stat(idx)
            files = os.listdir(self.d)
            r = subprocess.run(cmd, capture_output=True, preexec_fn=limit_write)
            self.assertEqual(r.returncode, 1, r.stderr)
            self.assertNotIn(b"Traceback", r.stderr)
            self.assertEqual(os.stat(idx).st_ino, before.st_ino)
            self.assertEqual(os.stat(idx).st_size, before.st_size)
            self.assertCountEqual(os.listdir(self.d), files)

    def test_direct_lookup_cross_language(self):
        rows = [("%04d " % (i // 3) + "x" * (i % 37) + "\n").encode() for i in range(3000)]
        src = self.write("sorted", b"".join(rows))
        for writer, reader in (BOTH, BOTH[::-1]):
            args = ["-q", "-i", src + ".idx"]
            r = run(writer, *args, "-f", "-b", "-C", "31", "-P", "4", src)
            self.assertEqual(r.returncode, 0, r.stderr)
            inode = os.stat(src + ".idx").st_ino
            for start in [1, 2, 501, 2999, 3000, 3001]:
                r = run(reader, *args, "-S", str(start), "-N", "3", src)
                self.assertEqual(r.stdout, b"".join(rows[start-1:start+2]), r.stderr)
            for key in [0, 1, 555, 999, 1000]:
                r = run(reader, *args, "-G", "%04d" % key, "-N", "3", src)
                self.assertEqual(r.stdout, b"".join(rows[key*3:key*3+3]), r.stderr)
            self.assertEqual(os.stat(src + ".idx").st_ino, inode)

    def test_long_lines_nul_and_unterminated_append(self):
        for exe in BOTH:
            src = self.write("large", b"\0a\n" + b"b" * (2**21 + 3) + b"\nc")
            args = ["-q", "-i", src + ".idx"]
            r = run(exe, *args, "-f", "-C", "3", "-N", "1", src)
            self.assertEqual(r.stdout, b"\0a\n", r.stderr)
            with open(src + ".idx", "rb") as fp:
                self.assertEqual(fp.readlines()[1].split()[2], b"3")
            with open(src, "ab") as fp:
                fp.write(b"cc\nd\n")
            r = run(exe, *args, "-S", "3", src)
            self.assertEqual(r.stdout, b"ccc\nd\n", r.stderr)

    def test_prefix_across_block_boundary(self):
        first = b"a" * (2**20 - 3) + b"\n"
        second = b"bcdefghijklmnop\n"
        src = self.write("prefix", first + second + b"z" * 15)
        for exe in BOTH:
            idx = src + ".idx"
            r = run(exe, "-q", "-b", "-f", "-i", idx, "-C", "15", "-P", "8", src)
            self.assertEqual(r.returncode, 0, r.stderr)
            with open(idx, "rb") as fp:
                entries = fp.readlines()[2:]
            self.assertEqual(entries[1].split()[2], b"bcdefghi")
            self.assertEqual(entries[-1].split(), [str(os.path.getsize(src)).encode(), b"3"])
            r = run(exe, "-i", idx, "-G", "bcde", "-N", "1", src)
            self.assertEqual(r.stdout, second, r.stderr)

    def test_malformed_headers_and_fragments(self):
        src = self.write("input", "aaa\nbbb\n")
        for row in ["0 8 2 0 0 1\n8 2\n", "0 8 2 9 -1 1\n8 2\n",
                    "0 8 2 999999999999 99999999999 1\n8 2\n",
                    "0 8 2 4 2 2\n4 1 aaa\n8 2\n", "0 8 2 4 0 2\n8 2\n"]:
            idx = self.write("bad.idx", src + "\n" + row)
            for exe in BOTH:
                r = run(exe, "-l", "-i", idx, src)
                self.assertEqual(r.returncode, 1, (row, r.stderr))
                self.assertNotIn(b"Traceback", r.stderr)

    def test_legacy_index_upgraded(self):
        src = self.write("input", "a\nb\nccccccc\n")
        for exe in BOTH:
            idx = self.write("old.idx", src + "\n0 12 3 4 0 3\n4 1\n8 2\n12 3\n")
            r = run(exe, "-i", idx, "-S", "3", src)
            self.assertEqual(r.stdout, b"ccccccc\n", r.stderr)
            with open(idx, "rb") as fp:
                self.assertEqual(len(fp.readlines()[1].split()), 10)

    def test_broken_pipe_quiet(self):
        src = self.make_sample(nlines=1000)
        for exe in BOTH:
            idx = os.path.join(self.d, os.path.basename(exe) + ".pipe.hindex")
            run(exe, "-b", "-q", "-i", idx, src)
            p1 = subprocess.Popen([exe, "-q", "-i", idx, src], stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            p2 = subprocess.Popen(["head", "-n", "3"], stdin=p1.stdout, stdout=subprocess.PIPE)
            p1.stdout.close()
            out, _ = p2.communicate()
            _, err = p1.communicate()
            self.assertEqual(len(out.splitlines()), 3)
            self.assertNotIn(b"Traceback", err)


if __name__ == "__main__":
    unittest.main()
