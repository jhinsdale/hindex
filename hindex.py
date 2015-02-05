#!/usr/bin/python3
"""hindex.py -- a Huge file INDEXer

Utility to index huge line-oriented files for extraction of ranges of lines.

This utility indexes very large line-oriented files, many gigabytes in
size with millions of lines, and then allows quickly extracting ranges
of lines, by line number, or, when the data are sorted, by ranges of
content of the line, specifically, leading portion of the line (e.g
timestamps in logs).

The index file format is a two-line header followed by one or more
index entries.  The index file header is two lines:
    <filename>
    <file_mtime> <file_size> <file_lines> <chunk_size> <snaplen> <nentry> <device> <inode> <ctime_sec> <ctime_nsec>
where:
* <filename> is the name of the source data file indexed
* <file_mtime> is the Unix epoch modified time of <filename>
* <file_size> is the size in bytes of <filename> when indexed
* <file_lines> is the number lines in <filename> when indexed
* <chunk_size> is the minimum number of bytes per index entry
* <snaplen> is the number of leading bytes of lines snapped
  for searching.  The file must be ordered by this leading substring
* <nentry> is the number of index entries that follow
* <device> and <inode> identify the source
* <ctime_sec> and <ctime_nsec> record its status change time

The format of each index entry line in the index file is:
    <filepos> <line_number> [<content>]
where:
* <filepos> is the zero-origin file position of the start of <line_number>
* <line_number> is the zero-origin line number that begins at <filepos>
* <content> is optional and gives a leading substring of the line
  known to be less than or equal to the line at <line_number>.  The
  length of the substring is capped at <snaplen>

The final line in the index represents the conceptual line that starts
at "EOF" and so will have <filepos> equal to the file size,
<line_number> equal to the number of lines in the file, and <content>
usually absent.

The <content> field will be present when -P/--snaplen was given when
building the index, and must be available when searching on ranges of
line content.
"""

import sys
import math
import tempfile
import os
import argparse
import hashlib
import time
from dataclasses import dataclass, field
from typing import Optional

VERSION = '0.9'

# Defaults
DEFAULT_CHUNK_SIZE = 1 * 1000 * 1000

# Index dir and filenaming
DEFAULT_INDEX_DIR = '/tmp'
INDEX_HASH_PREFIX = 'f_'
INDEX_SUFFIX = '.hindex'

# Index states of existence, freshness, validity
MAX_SNAPLEN = 16 << 20
INDEX_STATUS_ABSENT = 0
INDEX_STATUS_FRESH = 1
INDEX_STATUS_STALE = 2
INDEX_STATUS_INVALID = 3
INDEX_STATUS_NAME = {
    INDEX_STATUS_ABSENT: 'Not found',
    INDEX_STATUS_FRESH: 'Up to date',
    INDEX_STATUS_STALE: 'Out of date (needs refresh)',
    INDEX_STATUS_INVALID: 'Invalid (needs rebuild)',
}

INDEX_PROGRESS_INTERVAL = 100 * 1000 * 1000


@dataclass
class IndexInfo:  # pylint: disable=too-many-instance-attributes
    """All information about a file's index, returned by get_index_info."""
    source: Optional[os.stat_result] = None
    status: int = INDEX_STATUS_ABSENT
    file_size: Optional[int] = None
    file_lines: Optional[int] = None
    last_file_size: Optional[int] = None
    last_file_lines: Optional[int] = None
    file_mtime: Optional[float] = None
    index_file_size: Optional[int] = None
    index_mtime: Optional[float] = None
    chunk_size: Optional[int] = None
    snaplen: Optional[int] = None
    entries: list = field(default_factory=list)


@dataclass
class IndexOptions:
    """User-supplied options controlling index creation."""
    chunk_size: int = DEFAULT_CHUNK_SIZE
    snaplen: Optional[int] = None
    quiet: bool = False
    verbose: bool = False
    force: bool = False
    dryrun: bool = False
    for_content_search: bool = False


@dataclass
class SearchOptions:  # pylint: disable=too-many-instance-attributes
    """User-supplied options controlling file search and output."""
    output_file: Optional[str] = None
    start: Optional[int] = None
    end: Optional[int] = None
    greater_than: Optional[str] = None
    less_than: Optional[str] = None
    count: Optional[int] = None
    line_number: bool = False
    verbose: bool = False


def index_file(filename, index_filename, opts, query=None):
    """
    Index a file if needed.  Checks to see if already fully built, and if not will build it.
    For dry run, just shows what would be built.
    """

    # Get current index info (skip parsing old entries on -f rebuild unless verbose)
    try:
        info = get_index_info(filename, index_filename, skip_entries=opts.force and not opts.verbose,
                              query=None if opts.force else query)
    except ValueError as exc:
        return False, str(exc)
    exists = (info.status != INDEX_STATUS_ABSENT)

    # Report newly indexed file
    if not exists:
        if opts.for_content_search and not opts.snaplen:
            return False, 'Need to specify -P/--snaplen <snaplen> for new index when using -G/--greater-than or -L/--less-than'
        if not opts.quiet:
            action = 'Would create' if opts.dryrun else 'Creating'
            fmt = '{} new index "{}" on "{}" {:,d} bytes ... please wait ... (-q/--quiet to suppress)'
            _error(fmt.format(action, index_filename, filename, info.file_size))

    # Report status
    if opts.verbose:
        if info.status == INDEX_STATUS_ABSENT:
            fmt = 'Index "{}" on "{}" not found'
            _error(fmt.format(index_filename, filename))
        elif info.status == INDEX_STATUS_FRESH:
            fmt = 'Index "{}" on "{}" is up to date, {:,d} bytes / {:,d} lines'
            _error(fmt.format(index_filename, filename, info.file_size, info.file_lines))
        elif info.status == INDEX_STATUS_INVALID:
            fmt = 'Index "{}" on "{}" requires a rebuild'
            _error(fmt.format(index_filename, filename))
        elif info.status == INDEX_STATUS_STALE:
            fmt = 'Index "{}" on "{}" was made on older file {:,d} bytes / {:,d} lines < current size {:,d} bytes ... appending index ...'
            _error(fmt.format(index_filename, filename, info.last_file_size, info.last_file_lines, info.file_size))

        if opts.force and exists and info.chunk_size and _changed(info.chunk_size, opts.chunk_size):
            fmt = 'Note: Chunk size for index "{}" on "{}" changed from {} to {}'
            _error(fmt.format(index_filename, filename, info.chunk_size, opts.chunk_size))

        if opts.force and exists and info.snaplen and _changed(info.snaplen, opts.snaplen):
            fmt = 'Note: Snap len for index "{}" on "{}" changed from {} to {}'
            _error(fmt.format(index_filename, filename, info.snaplen, opts.snaplen))

    # Preserve existing chunk_size and snaplen on incremental refresh
    use_chunk_size = opts.chunk_size
    use_snaplen = opts.snaplen
    if not opts.force and exists:
        if info.chunk_size:
            use_chunk_size = info.chunk_size
        if info.snaplen is not None:
            use_snaplen = info.snaplen or None

    if opts.for_content_search and not use_snaplen:
        return False, 'Content search requires an index built with -P/--snaplen'

    # Reset entries if force-rebuild
    if opts.force:
        info.entries = []
        if not opts.quiet:
            fmt = 'Option -f/--force given, forcing rebuild of index "{}" on "{}" {:,d} bytes (-q/--quiet to suppress)'
            _error(fmt.format(index_filename, filename, info.file_size))
    elif info.status == INDEX_STATUS_FRESH:
        # Nothing to do if index is up to date
        return True, (info.file_size, info.file_lines, info.file_mtime, info.entries)

    # Fast O(1) dry-run estimate without scanning the entire file
    if opts.dryrun:
        base_pos = info.entries[-1][0] if (not opts.force and info.entries) else 0
        remaining = max(0, info.file_size - base_pos)
        est_new = (remaining + use_chunk_size - 1) // use_chunk_size if remaining > 0 else (1 if info.file_size == 0 else 0)
        est_total = (len(info.entries) if not opts.force else 0) + est_new
        action = 'refresh' if exists else 'create'
        _error('Would {} index "{}" with ~{} entries\n'.format(action, index_filename, est_total))
        return True, (info.file_size, info.file_lines, info.file_mtime, info.entries)

    # Write new or appended entries
    chunk_bytes_read = 0
    try:
        src_fp_ctx = open(filename, 'rb')
    except OSError as exc:
        return False, 'Cannot read data file "{}": {}'.format(filename, exc)
    with src_fp_ctx as src_fp:
        line_start = 0
        lineno = 0
        last_line = None
        if not opts.force and info.entries:
            # Restore state from last indexing
            last_pos, lineno = info.entries[-1][:2]
            src_fp.seek(last_pos)
            line_start = last_pos
            if use_snaplen:
                last_line = info.entries[-1][2]
        # Scan file and enumerate entries
        tot_bytes_read = 0
        tot_bytes_to_read = info.file_size - line_start
        last_report_bytes = 0
        if not use_snaplen:
            # Fast block-scanning path when snaplen is not requested
            block_size = 1 << 20
            at_line_start = True
            while True:
                buf = src_fp.read(block_size)
                if not buf:
                    break
                buf_len = len(buf)
                pos = 0
                while pos < buf_len:
                    if at_line_start and chunk_bytes_read and chunk_bytes_read >= use_chunk_size:
                        info.entries.append((line_start, lineno))
                        chunk_bytes_read = 0
                    need = use_chunk_size - chunk_bytes_read
                    if need <= 0:
                        # Still mid-line after crossing chunk boundary; advance to end of line
                        nl = buf.find(b'\n', pos)
                        if nl < 0:
                            span = buf_len - pos
                            chunk_bytes_read += span
                            line_start += span
                            pos = buf_len
                            at_line_start = False
                        else:
                            span = nl - pos + 1
                            lineno += 1
                            chunk_bytes_read += span
                            line_start += span
                            pos = nl + 1
                            at_line_start = True
                    elif pos + need >= buf_len:
                        # Rest of block won't cross a chunk boundary
                        span = buf_len - pos
                        lineno += buf.count(b'\n', pos)
                        chunk_bytes_read += span
                        line_start += span
                        pos = buf_len
                        at_line_start = (buf[-1] == 10)
                    else:
                        nl = buf.find(b'\n', pos + need - 1)
                        if nl < 0:
                            # No newline yet before end of block
                            span = buf_len - pos
                            lineno += buf.count(b'\n', pos)
                            chunk_bytes_read += span
                            line_start += span
                            pos = buf_len
                            at_line_start = False
                        else:
                            span = nl - pos + 1
                            lineno += buf.count(b'\n', pos, nl + 1)
                            line_start += span
                            pos = nl + 1
                            chunk_bytes_read = use_chunk_size
                            at_line_start = True
                tot_bytes_read += buf_len
                last_report_bytes += buf_len
                if not opts.quiet and last_report_bytes >= INDEX_PROGRESS_INTERVAL:
                    if tot_bytes_to_read > 0:
                        fmt = 'Indexed {:5.1f}% = {:,d} / {:,d} bytes of "{}" (-q/--quiet to suppress)'
                        _error(fmt.format(100.0 * float(tot_bytes_read)/tot_bytes_to_read, tot_bytes_read, tot_bytes_to_read, filename))
                    else:
                        fmt = 'Indexed {:,d} bytes of "{}" (-q/--quiet to suppress)'
                        _error(fmt.format(tot_bytes_read, filename))
                    last_report_bytes = 0
            if not at_line_start:
                lineno += 1
        else:
            for line in src_fp:
                if chunk_bytes_read >= use_chunk_size:
                    info.entries.append((line_start, lineno, last_line))
                    chunk_bytes_read = 0
                frag = line[:use_snaplen].rstrip(b'\n')
                if 0 in frag:
                    return False, 'NUL in -P prefix'
                if last_line is not None and frag < last_line:
                    return False, 'unordered data in "{}" at line {} (-P {})'.format(
                        filename, lineno + 1, use_snaplen)
                last_line = frag
                bytes_read = len(line)
                chunk_bytes_read += bytes_read
                tot_bytes_read += bytes_read
                last_report_bytes += bytes_read
                line_start += bytes_read
                lineno += 1
                if not opts.quiet and last_report_bytes >= INDEX_PROGRESS_INTERVAL:
                    if tot_bytes_to_read > 0:
                        fmt = 'Indexed {:5.1f}% = {:,d} / {:,d} bytes of "{}" (-q/--quiet to suppress)'
                        _error(fmt.format(100.0 * float(tot_bytes_read)/tot_bytes_to_read, tot_bytes_read, tot_bytes_to_read, filename))
                    else:
                        fmt = 'Indexed {:,d} bytes of "{}" (-q/--quiet to suppress)'
                        _error(fmt.format(tot_bytes_read, filename))
                    last_report_bytes = 0

    # Both scanners defer a checkpoint until another line starts.
    info.entries.append((line_start, lineno))

    # Warn if file grew while we were indexing it
    if line_start < info.file_size:
        fmt = 'File "{}" was originally {:,d} bytes but shrank to {:,d} while indexing it'
        return False, fmt.format(filename, info.file_size, line_start)
    if line_start > info.file_size:
        if opts.verbose:
            fmt = 'Warning: File "{}" grew from {:,d} to at least {:,d} bytes while indexing it'
            _error(fmt.format(filename, info.file_size, line_start))
        # Store the updated amount of data indexed
        info.file_size = line_start

    # Publish only after successful flush and close in the same directory.
    src = info.source
    temp = tempfile.NamedTemporaryFile(dir=os.path.dirname(os.path.abspath(index_filename)),
                                       prefix='.hindex-', delete=False)
    try:
        with temp:
            temp.write(os.fsencode(filename) + b'\n')
            header = (info.file_mtime, info.file_size, lineno, use_chunk_size, use_snaplen or 0,
                      len(info.entries), src.st_dev, src.st_ino, *divmod(src.st_ctime_ns, 10**9))
            temp.write(b'%.6f %d %d %d %d %d %d %d %d %d\n' % header)
            for entry in info.entries:
                fragment = b' ' + entry[2] if len(entry) == 3 else b''
                temp.write(b'%d %d%s\n' % (entry[0], entry[1], fragment))
        os.replace(temp.name, index_filename)
    except BaseException:
        try:
            os.unlink(temp.name)
        except FileNotFoundError:
            pass
        raise
    if opts.verbose:
        action = 'updated' if info.status == INDEX_STATUS_STALE else 'created'
        fmt = 'Index "{}" {} on "{}" {:,d} bytes / {:,d} lines'
        _error(fmt.format(index_filename, action, filename, line_start, lineno))

    return True, (info.file_size, lineno, info.file_mtime, info.entries)


def _entry(row, info):
    fields = row[:-1].split(b' ', 2)
    if not row.endswith(b'\n') or len(fields) < 2 or b'\0' in row:
        raise ValueError('Malformed index entry')
    pos, lines = map(int, fields[:2])
    if not (0 <= lines <= pos <= info.last_file_size and lines <= info.last_file_lines):
        raise ValueError('Invalid index offset or line number')
    if len(fields) == 3:
        if not info.snaplen or len(fields[2]) > info.snaplen:
            raise ValueError('Invalid index fragment')
        return pos, lines, fields[2]
    if info.snaplen and pos < info.last_file_size:
        raise ValueError('Missing index fragment')
    return pos, lines


def _lookup(fp, info, query, count):
    """Bisect byte offsets, rounding probes forward to whole text rows."""
    lo = fp.tell()
    tail = b'%d %d\n' % (info.file_size, info.file_lines)
    end = hi = info.index_file_size - len(tail)
    if end < lo or (end == lo) != (count == 1):
        raise ValueError('Truncated index')
    fp.seek(end - 1)
    if fp.read(len(tail)+1) != b'\n' + tail:
        raise ValueError('Invalid final index entry')
    key = _s2b(query.greater_than) if query.greater_than is not None else None
    while (query.start or key is not None) and lo < hi:
        mid = (lo + hi) // 2
        fp.seek(mid - 1)
        fp.readline()
        if fp.tell() >= end:
            hi = mid
            continue
        entry = _entry(fp.readline(), info)
        if key is None:
            before = entry[1] < query.start
        else:
            before = len(entry) == 3 and entry[2] < key[:len(entry[2])]
        if before:
            info.entries = [entry]
            lo = fp.tell()
        else:
            hi = mid


def get_index_info(filename, index_filename, skip_entries=False, query=None):
    """Read all rows for listing and refresh, or just the checkpoint for a query."""
    info = IndexInfo()
    if '\n' in filename:
        raise ValueError('Newline in data filename')
    src = info.source = os.stat(filename)
    info.file_size, info.file_mtime = src.st_size, src.st_mtime
    try:
        fp = open(index_filename, 'rb')
    except FileNotFoundError:
        return info
    with fp:
        st = os.fstat(fp.fileno())
        info.index_file_size, info.index_mtime = st.st_size, st.st_mtime
        if fp.readline() != os.fsencode(filename) + b'\n':
            raise ValueError('Name mismatch in index "{}"'.format(index_filename))
        fields = fp.readline().split()
        if len(fields) not in (6, 10):
            raise ValueError('Invalid header in "{}"'.format(index_filename))
        mtime = float(fields[0])
        size, lines, info.chunk_size, info.snaplen, count = map(int, fields[1:6])
        info.last_file_size, info.last_file_lines = size, lines
        if not (math.isfinite(mtime) and bool(size) == bool(lines) and 0 <= lines <= size < 2**63 and
                0 <= info.snaplen < info.chunk_size < 2**63 and info.snaplen <= MAX_SNAPLEN
                and 0 < count <= min(st.st_size // 4, 2**31 - 1)):
            raise ValueError('Invalid header values in "{}"'.format(index_filename))
        identity = tuple(map(int, fields[6:]))
        if identity and (any(x < 0 or x >= 2**64 for x in identity) or identity[-1] >= 10**9):
            raise ValueError('Invalid source identity')
        if skip_entries or identity[:2] != (src.st_dev, src.st_ino) or size > src.st_size:
            info.status = INDEX_STATUS_INVALID
            if identity or skip_entries:
                return info
        elif size == src.st_size:
            if identity[2:] != divmod(src.st_ctime_ns, 10**9) or abs(mtime - src.st_mtime) >= 1e-6:
                info.status = INDEX_STATUS_INVALID
                return info
            info.status = INDEX_STATUS_FRESH
            info.file_lines = lines
            if query is not None:
                _lookup(fp, info, query, count)
                return info
        else:
            info.status = INDEX_STATUS_STALE
        for row in fp:
            entry = _entry(row, info)
            if info.entries and (entry[0] <= info.entries[-1][0] or entry[1] <= info.entries[-1][1]):
                raise ValueError('Unordered index entries')
            info.entries.append(entry)
        if len(info.entries) != count or info.entries[-1][:2] != (size, lines):
            raise ValueError('Invalid index count or final entry')
        if not identity:
            info.entries.clear()
        elif info.status == INDEX_STATUS_STALE:
            info.entries.pop()
    return info


def main():
    """
    Main driver
    """

    parser = argparse.ArgumentParser(description='hindex - Huge file INDEXer, version {}'.format(VERSION))

    # Mode of operation options (default mode is line output)
    g_mode = parser.add_argument_group('Mode of operation (default is extract and print lines)')
    g_mode.add_argument('-b', '--build-only', action='store_true', help='Build index(es) only on FILE(s), no output [False]')
    g_mode.add_argument('-l', '--list', action='store_true', help='Just list info for FILE(s), more with -v/--verbose [False]')
    g_mode.add_argument('-x', '--delete', action='store_true', help='Delete index file if it exists [False]')
    g_mode.add_argument('-d', '--dry-run', action='store_true', help='Dry run: only show what would do [False]')

    # Search options
    g_search = parser.add_argument_group('Search options')
    g_search.add_argument('-S', '--start', type=int, metavar='LINENO', help='Line-number search: start at source line LINENO [1]')
    g_search.add_argument('-E', '--end', type=int, metavar='LINENO', help='Line-number search: end at source line LINENO [None]')
    g_search.add_argument('-G', '--greater-than', metavar='MINVAL', help='Content search for lines >= MINVAL in sorted file (see -P/--snaplen) [None]')
    g_search.add_argument('-L', '--less-than', metavar='MAXVAL', help='Content search for lines <= MAXVAL in sorted file (see -P/--snaplen) [None]')
    g_search.add_argument('-N', '--count', type=int, metavar='LINES', help='Limit output to at most LINES lines [None]')

    # Output options
    g_output = parser.add_argument_group('Output options')
    g_output.add_argument('-o', '--output', metavar='FILE', help='Output to FILE instead of default stdout [stdout]')
    g_output.add_argument('-n', '--line-number', action='store_true', help='Include original line number in output [False]')
    g_output.add_argument('-q', '--quiet', action='store_true', help='Limit messages to a minimum [False]')
    g_output.add_argument('-v', '--verbose', action='store_true', help='More verbose output when indexing, listing or searching [False]')

    # Index build options
    g_build = parser.add_argument_group('Index build options')
    g_build.add_argument('-f', '--force', action='store_true', help='Force (re-)build of index [False]')
    g_build.add_argument('-P', '--snaplen', metavar='BYTES', type=int, help='Capture leading BYTES bytes of each line for content search [None]')
    g_build.add_argument('-C', '--chunk-size', metavar='BYTES', type=int, default=DEFAULT_CHUNK_SIZE, help='Create index entries every BYTES bytes [{}]'.format(DEFAULT_CHUNK_SIZE))

    # Index file name and location options
    g_index = parser.add_argument_group('Index file name and location options')
    g_index.add_argument('-i', '--index-file', metavar='INDEX', help='Use explicit index file INDEX (else generate) [None]')
    g_index.add_argument('-D', '--index-dir', metavar='DIR', help='Store indexes in DIR, "." means use dir of file [{}]'.format(DEFAULT_INDEX_DIR))
    g_index.add_argument('-H', '--hidden', action='store_true', help='Prefix index files with dot (.) to make them hidden [False]')
    g_index.add_argument('-F', '--fullname', action='store_true', help='Use full name of file + "{}" for index name instead of hash (requires -D .) [False]'.format(INDEX_SUFFIX))

    # Input data
    parser.add_argument('files', nargs='+', metavar='FILE', help='Search/index lines in FILE(s) (required)')

    args = parser.parse_args()

    def usage_error(msg):
        "Show usage error and return False"
        sys.stderr.write('ERROR: {}\n'.format(msg))
        parser.print_help()
        return False

    ### VALIDATE OPTIONS
    nfile = len(args.files)
    if nfile > 1 and args.index_file:
        return usage_error('Can only specify explicit index file with -i/--index-file when indexing a single file, not {}'.format(nfile))

    search_opts = (('-S/--start', args.start), ('-E/--end', args.end),
                   ('-G/--greater-than', args.greater_than), ('-L/--less-than', args.less_than),
                   ('-N/--count', args.count))
    search_opt_given = None
    for opt, val in search_opts:
        if val is not None:
            search_opt_given = (opt, val)
            break

    # Check line range and count options
    if args.start is not None and args.start < 1:
        return usage_error('Value {} for -S/--start must be positive'.format(args.start))
    if args.end is not None and args.end < 1:
        return usage_error('Value {} for -E/--end must be positive'.format(args.end))
    if args.count is not None and args.count < 0:
        return usage_error('Value {} for -N/--count must be non-negative'.format(args.count))

    # Can't both search and list
    if args.list and search_opt_given:
        opt, val = search_opt_given
        return usage_error('Search option {} = {} not compatible with -l/--list'.format(opt, val))

    # Can't search, list or build with delete
    if args.delete:
        if search_opt_given:
            opt, val = search_opt_given
            return usage_error('Search option {} = {} not compatible with -x/--delete'.format(opt, val))
        if args.list or args.build_only:
            return usage_error('Cannot mix -x/--delete with -l/--list or -b/--build-only')

    # Imply build_only if multiple files and no search options given
    build_only = args.build_only
    if nfile > 1:
        if search_opt_given:
            opt, val = search_opt_given
            return usage_error('Search option {} = {} not compatible with multiple files ({})'.format(opt, val, nfile))
        if not build_only:
            if args.verbose:
                _error('[Building indexes only since multiple files ({}) given]'.format(nfile))
            build_only = True

    # Check content search options
    if (args.greater_than or args.less_than) and args.snaplen and args.verbose:
        if args.greater_than and len(_s2b(args.greater_than)) > args.snaplen:
            _error('-G/--greater-than value "{}" longer than snaplen of {}'.format(args.greater_than, args.snaplen))
        if args.less_than and len(_s2b(args.less_than)) > args.snaplen:
            _error('-L/--less-than value "{}" longer than snaplen of {}'.format(args.less_than, args.snaplen))

    # Warn if inconsistent range and max count
    if args.verbose and all(optval is not None for optval in (args.start, args.end, args.count)):
        start_end_range = args.end - args.start + 1
        if args.count > start_end_range:
            _error('Warning: line count implied by --start and --end ({}) will override max --count {}'.format(start_end_range, args.count))
        elif args.count < start_end_range:
            _error('Warning: max --count {} will override line count implied by --start and --end ({})'.format(args.count, start_end_range))

    # Check search by line number or content, but not both
    if (args.start is not None or args.end is not None) and (args.greater_than is not None or args.less_than is not None):
        return usage_error('Cannot mix line number search -S/--start -E/--end with content search -G/--greater-than -L/--less-than')

    # Check index build options
    index_dir = args.index_dir if args.index_dir else DEFAULT_INDEX_DIR
    if index_dir != '.':
        if not os.path.isdir(index_dir):
            return usage_error('Index directory "{}" not found or not a directory'.format(index_dir))
        if args.fullname and args.index_dir:
            return usage_error('Cannot store derived-named indexes with -F/--fullname in directory "{}" ... only -D/--index-dir of "." (same as file) may be used.'.format(index_dir))
    if args.fullname and not args.index_dir:
        index_dir = '.'
        if args.verbose:
            _error('-F/--full-name given, presuming -D/--index-dir . (indexes in same directory as files)')
    if not 0 < args.chunk_size < 2**63:
        return usage_error('Chunk size -C/--chunk-size {} not a positive integer'.format(args.chunk_size))
    if args.snaplen is not None and not 0 < args.snaplen <= MAX_SNAPLEN:
        return usage_error('Snap len -P/--snaplen {} must be between 1 and {}'.format(args.snaplen, MAX_SNAPLEN))
    if args.snaplen is not None and args.snaplen >= args.chunk_size:
        return usage_error('Snap len -P/--snaplen {} must be less than -C/--chunk-size {}'.format(args.snaplen, args.chunk_size))

    # Check search range options are sensible and warn if not
    if not args.quiet:
        if args.count == 0:
            _error('Warning: -N/--count of 0 given ... no lines will be output.  Use -q/--quiet to suppress this message')
        if args.end is not None and args.start is not None and args.end < args.start:
            fmt = 'Warning: -E/--end {} precedes -S/--start {} ... no lines will be output.  Use -q/--quiet to suppress this message'
            _error(fmt.format(args.end, args.start))
        if args.greater_than is not None and args.less_than is not None and args.greater_than > args.less_than:
            fmt = 'Warning: -L/--less-than "{}" precedes -G/--greater-than "{}" ... no lines will be output.  Use -q/--quiet to suppress this message'
            _error(fmt.format(args.less_than, args.greater_than))

    ### PROCESS FILES

    if args.dry_run and not args.quiet:
        _error('DRY RUN MODE ... will not touch any files')

    idx_opts = IndexOptions(
        chunk_size=args.chunk_size,
        snaplen=args.snaplen,
        quiet=args.quiet,
        verbose=args.verbose,
        force=args.force,
        dryrun=args.dry_run,
        for_content_search=args.greater_than is not None or args.less_than is not None,
    )
    srch_opts = SearchOptions(
        output_file=args.output,
        start=args.start,
        end=args.end,
        greater_than=args.greater_than,
        less_than=args.less_than,
        count=args.count,
        line_number=args.line_number,
        verbose=args.verbose,
    )

    success = True
    for filename in args.files:
        # Get the index file to delete, build, list ...
        filename_full = os.path.realpath(filename)
        if not os.path.isfile(filename_full):
            return _error('Not a file: "{}"'.format(filename_full))
        index_filename = args.index_file
        if not index_filename:
            index_filename = get_index_filename(filename_full, index_dir, args.hidden, args.fullname)
            if not index_filename:
                return _error('Problems indexing "{}"'.format(filename))

        # Check delete
        if args.delete:
            if os.path.exists(index_filename):
                if args.dry_run:
                    action = 'Would delete'
                else:
                    try:
                        os.unlink(index_filename)
                    except OSError as exc:
                        _error('Could not delete "{}": {}'.format(index_filename, exc))
                        success = False
                        break
                    action = 'Deleted'
                if not args.quiet:
                    _error('{} index "{}" on "{}" (use -q/--quiet to suppress this message)'.format(action, index_filename, filename_full))
            elif args.verbose:
                _error('Warning: index "{}" on "{}" not found for delete'.format(index_filename, filename_full))
            continue

        # List info only
        if args.list:
            try:
                info = get_index_info(filename_full, index_filename)
            except ValueError as exc:
                _error('ERROR: ' + str(exc))
                success = False
                break
            print_index_info(filename_full, index_filename, info, args.verbose)
            continue

        # Check or create the index
        i_success, i_result = index_file(filename_full, index_filename, idx_opts, srch_opts)
        if not i_success:
            _error('ERROR: ' + i_result)
            success = False
            break
        _, file_lines, _, entries = i_result

        # Nothing to do if just indexing or dry run
        if build_only or args.dry_run:
            continue

        # Search the file for lines
        success = search_file(filename_full, index_filename, file_lines, entries, srch_opts)
        if not success:
            break

    return success


def search_file(filename_full, index_filename, file_lines, entries, opts):
    """
    Search file for lines and output
    """

    # Handle zero count case
    if opts.count == 0:
        return True

    # Check non-overlapping ranges
    if opts.start is not None and opts.end is not None and opts.start > opts.end:
        return True
    if opts.greater_than is not None and opts.less_than is not None and opts.greater_than > opts.less_than:
        return True

    # Check if start is beyond the end of data
    if opts.start is not None and opts.start > file_lines and opts.verbose:
        _error('Start line {:,d} > {:,d} lines in file "{}" ... nothing will be output'.format(opts.start, file_lines, filename_full))

    # Starting offset and current line
    line_start = 0
    lineno = 0

    # Seek to offset of start line number (binary search)
    if opts.start is not None and entries:
        lo, hi = 0, len(entries)
        while lo < hi:
            mid = lo + (hi - lo) // 2
            if opts.start <= entries[mid][1]:
                hi = mid
            else:
                lo = mid + 1
        if lo > 0:
            line_start, lineno = entries[lo - 1][:2]

    # Content search (-G or -L) requires an index built with -P/--snaplen
    if opts.greater_than is not None or opts.less_than is not None:
        if len(entries) > 1 and len(entries[0]) < 3:
            return _error('ERROR: -G/-L given, but "{}" does not appear to have been indexed with -P/--snaplen'.format(index_filename))

    # Seek to offset of start of content range (binary search)
    greater_than = bytes(opts.greater_than, 'utf-8') if opts.greater_than is not None else None
    if greater_than is not None and entries:
        ngreater = len(greater_than)
        lo, hi = 0, len(entries)
        while lo < hi:
            mid = lo + (hi - lo) // 2
            flds = entries[mid]
            ncmp = ngreater if len(flds) < 3 else min(ngreater, len(flds[2]))
            if len(flds) < 3 or greater_than[:ncmp] <= flds[2][:ncmp]:
                hi = mid
            else:
                lo = mid + 1
        if lo > 0:
            line_start, lineno = entries[lo - 1][:2]

    # Open output file, or use stdout
    close_fp = False
    if opts.output_file and opts.output_file != '-':
        try:
            out_fp = open(opts.output_file, 'wb')
            close_fp = True
        except OSError as exc:
            return _error('Cannot write output "{}": {}'.format(opts.output_file, exc))
    else:
        out_fp = sys.stdout.buffer

    less_than = bytes(opts.less_than, 'utf-8') if opts.less_than is not None else None

    # Read lines from file and copy to output
    noutput = 0
    try:
        with open(filename_full, 'rb') as src_fp:

            # Go to initial position
            if line_start:
                src_fp.seek(line_start)

            # Copy out lines until limit reached
            while True:

                # Truncate by end line
                if opts.end is not None and lineno >= opts.end:
                    break

                # Truncate based on count
                if opts.count is not None and noutput >= opts.count:
                    break

                # Read and copy out line
                line = src_fp.readline()
                if not line:
                    break

                # Truncate based on max content filter
                if less_than is not None and line[:len(less_than)] > less_than:
                    break

                lineno += 1

                # Skip if not yet reached start line
                if opts.start is not None and lineno < opts.start:
                    continue

                # Skip if not yet reached the min content filter
                if greater_than is not None and line < greater_than:
                    continue

                # Output line
                if opts.line_number:
                    out_fp.write(_s2b('{:,}: '.format(lineno)))
                out_fp.write(line)
                noutput += 1
    except BrokenPipeError:
        return True
    finally:
        if close_fp:
            out_fp.close()
    return True


def print_index_info(filename_full, index_filename, info, verbose):
    """
    Output info for file and its index
    """
    def out_size(num):
        "Format an int with commas"
        return '{:15,d}'.format(num)
    def out_tm(epoch):
        "Format an epoch timestamp readably"
        return time.strftime('%Y-%m-%d %H:%M:%S %Z', time.localtime(epoch))
    def out_line(prompt, line):
        "Format a line with prompt and value"
        _out(_s2b('{:<17s}{}\n'.format(prompt + ':', line)))
    out_line('Data file', filename_full)
    out_line('File modified', out_tm(info.file_mtime))
    out_line('Index file', index_filename)
    if info.index_mtime is not None:
        out_line('Index modified', out_tm(info.index_mtime))
    out_line('Index status', INDEX_STATUS_NAME[info.status])
    out_line('File size', out_size(info.file_size))
    if info.index_file_size is not None:
        out_line('Index file size', out_size(info.index_file_size))
    if info.chunk_size is not None:
        out_line('Index chunk size', out_size(info.chunk_size))
    if info.snaplen:
        out_line('Index snap len', out_size(info.snaplen))
    if info.file_lines is not None:
        out_line('File lines', out_size(info.file_lines))
    if info.status != INDEX_STATUS_FRESH:
        if info.last_file_size is not None:
            out_line('Previous size', out_size(info.last_file_size))
        if info.last_file_lines is not None:
            out_line('Previous lines', out_size(info.last_file_lines))
    if info.status in (INDEX_STATUS_ABSENT, INDEX_STATUS_INVALID):
        return
    nentry = len(info.entries)
    out_line('No. entries', out_size(nentry))
    if verbose:
        output_header = False
        for i, flds in enumerate(info.entries):
            filepos, lineno = flds[:2]
            if len(flds) == 3:
                frag = flds[2]
            else:
                frag = None

            if not output_header:
                hdr1 = ' Entry   File position     Line number'
                hdr2 = '------  --------------  --------------'
                if frag:
                    hdr1 += '  Content'
                    hdr2 += '  ----------'
                print(hdr1)
                print(hdr2)
                output_header = True
                sys.stdout.flush()

            line_bytes = _s2b('{:6,d} {} {}'.format(i+1, out_size(filepos), out_size(lineno+1)))
            if frag:
                line_bytes += b'  ' + frag
            line_bytes += b'\n'
            _out(line_bytes)


def _error(msg):
    sys.stderr.write(msg)
    sys.stderr.write('\n')
    return False

def _out(data):
    try:
        sys.stdout.buffer.write(data)
    except BrokenPipeError:
        os._exit(1) # pylint: disable=protected-access

def get_index_filename(filename_full, index_dir, hidden, fullname):
    """
    Generate index filename given full ("real") path of source file name.
    Index dir is either a directory or if "." is same as filename.
    """
    if index_dir == '.':
        index_dir = os.path.dirname(filename_full)
    if fullname:
        index_base = os.path.basename(filename_full)
    else:
        index_base = INDEX_HASH_PREFIX + get_filename_hash(filename_full)
    if hidden:
        index_base = '.' + index_base
    if not os.path.isdir(index_dir):
        _error('Not a directory: "{}"'.format(index_dir))
        return None
    result = os.path.join(index_dir, index_base) + INDEX_SUFFIX
    return result


def get_filename_hash(filename):
    """
    Get hash of file to be indexed given full (real) path.
    """
    sha = hashlib.sha256()
    sha.update(filename.encode('utf-8'))
    return sha.hexdigest()

def _b2s(barr):
    "Decode UTF-8 bytes to string"
    return barr.decode('utf-8')

def _s2b(stringval):
    "Encode string as UTF-8 bytes"
    return stringval.encode('utf-8')

def _changed(old, new):
    "Return if value changed, coalescing false values"
    return (old and not new) or (not old and new) or (old and new and old != new)

if __name__ == '__main__':
    try:
        MAIN_SUCCESS = main()
    except (OSError, ValueError) as exc:
        MAIN_SUCCESS = _error('ERROR: {}'.format(exc))
    except KeyboardInterrupt:
        _error('\nAborted.\n')
        MAIN_SUCCESS = False
    sys.exit(0 if MAIN_SUCCESS else 1)
