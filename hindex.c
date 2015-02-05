/*

hindex.c - a Huge file INDEXer

*/

#include "hindex.h"

void _break() {}

int _min_of(int a, int b) {
  return a < b ? a : b;
}

/* Output to stderr and return false */
bool _error(char * s) {
  fprintf(stderr, "%s\n", s);
  return false;
}

/* Output to stdout */
void _out(char * s) {
  printf("%s\n", s);
}

/* Strip NL from string */
void _strip_nl(char *s) {
  if ( !s  || !*s )
    return;
  int len = strlen(s);
  if ( len && s[len-1] == '\n' )
    s[len-1] = '\0';
}

/* Format long int w/ commas. Pad to given len or if 0, shrink to fit */
char * _out_size(long long n, int len) {
  static char result[64];
  char buf[32];

  snprintf(buf, sizeof buf, "%lld", n);
  int ndig = strlen(buf);
  int ncommas = (ndig - 1 - (n < 0))/3;
  int len_needed = ndig + ncommas;
  if (len > 63) len = 63;
  if (!len || len < len_needed)
    len = len_needed;

  int src = ndig-1, dst = len-1;
  int ncopy = 0;
  result[len] = '\0';
  while ( src >= 0 ) {
    if (buf[src] != '-' && ncopy > 0 && (ncopy % 3) == 0) {
      result[dst] = ',';
      dst--;
    }
    result[dst] = buf[src];
    src--;
    dst--;
    ncopy++;
  }
  while (dst >= 0) {
    result[dst] = ' ';
    dst--;
  }
  return result;
}

/* Format double epoch */
char * _out_tm(long double tm) {
  static char result[BUFSIZE];
  time_t secs = floorl(tm);
  struct tm * ltime = localtime(&secs);
  strftime(result, 80, "%Y-%m-%d %H:%M:%S %Z", ltime);
  return result;
}
/* Put line to stdout */
void _out_line(char * prompt, char * line) {
  char p[BUFSIZE];
  snprintf(p, sizeof p, "%s:", prompt);
  printf("%-17s%s\n", p, line);
}

/* Get file size and mtime w/  nanos */
void _get_file_size_mtime(char *fn, long long * size, long double * mtime) {
  struct stat statinfo;
  if (stat(fn, &statinfo))
    return;
  if (size)
    *size = statinfo.st_size;
  if (mtime) {
    long double d = statinfo.st_mtime;
    d += (long double) statinfo.st_mtim.tv_nsec / 1000000000;
    *mtime = d;
  }
}

/* Convert string to long long */
long long _convert_ll(char * s, bool * valid) {
  errno = 0;
  char errc_c[1] = "";
  char * errc = errc_c;
  long long result = strtoll(s, &errc, 10);
  if (! *s || *errc || errno == EINVAL || errno == ERANGE)
    *valid = false;
  else
    *valid = true;
  return result;
}

/* Print usage w/ optional error and return false for exit(1) */
int usage_error(char * msg) {
  if (msg && *msg)
    fprintf(stderr, "%s\n", msg);
  fprintf(stderr, "%s", USAGE);
  return false;
}

/* Get a hash for a file name given full (real) path */
char * get_filename_hash(char * fn) {
  static char result[65];
  size_t len = strlen(fn);
  unsigned char hash[SHA256_DIGEST_LENGTH];
  SHA256((const unsigned char *)fn, len, hash);
  int i;
  for (i=0; i < SHA256_DIGEST_LENGTH; i++) {
    char hdig[3];
    snprintf(hdig, sizeof hdig, "%02x", hash[i]);
    result[i*2] = hdig[0];
    result[i*2 + 1] = hdig[1];
  }
  result[i*2] = '\0';
  return result;
}

/* Generate index filename give full ("real") path of source file name
   Index dir is either a directory or if "." is same as filename
 */
char * get_index_filename(char * filename_full, char * index_dir, bool hidden, bool fullname) {
  /* From the man page:
     Both dirname() and basename() may modify the contents of path, so it may be desirable to pass a copy when calling one of these functions.
  */
  char filename_full_copy_1[BUFSIZE], filename_full_copy_2[BUFSIZE], i_base[BUFSIZE], i_dir[BUFSIZE], result[BUFSIZE];
  struct stat statinfo;
  snprintf(filename_full_copy_1, sizeof filename_full_copy_1, "%s", filename_full);
  snprintf(filename_full_copy_2, sizeof filename_full_copy_2, "%s", filename_full);
  if (0 == strcmp(index_dir, "."))
    snprintf(i_dir, sizeof i_dir, "%s", dirname(filename_full_copy_1));
  else
    snprintf(i_dir, sizeof i_dir, "%s", index_dir);
  if (fullname)
    snprintf(i_base, sizeof i_base, "%s", basename(filename_full_copy_2));
  else
    snprintf(i_base, sizeof i_base, "%s%s", INDEX_HASH_PREFIX, get_filename_hash(filename_full));

  char * hidden_prefix = hidden ? "." : "";

  if (stat(i_dir, &statinfo) || !S_ISDIR(statinfo.st_mode)) {
    snprintf(result, sizeof result, "Not a directory: \"%s\"", index_dir);
    _error(result);
    return 0;
  }
  if (snprintf(result, sizeof result, "%s/%s%s%s", i_dir, hidden_prefix, i_base, INDEX_SUFFIX) >= (int)sizeof result) return NULL;
  return strdup(result);
}

/* Init a new entry */
void init_entry(struct entry * s) {
  s->filepos = -1;
  s->lineno = -1;
  s->frag = 0;
};

/* Reset a single entry */
void reset_entry(struct entry * s) {
  s->filepos = -1;
  s->lineno = -1;
  if ( s->frag )
    free(s->frag);
  s->frag = 0;
};

/* Clear out all entries */
void _reset_entries(struct hindex *idx) {
  int i;
  for ( i=0; i < idx->nentry; i++ )
    reset_entry(idx->entries + i);
  if ( idx->entries ) {
    free(idx->entries);
    idx->entries = 0;
  }
  idx->nentry = idx->maxentry = 0;
}

/* Append index entry, growing array */
void _append_index_entry(struct hindex * idx, long long filepos, long long lineno, unsigned char *frag) {
  if (idx->nentry == idx->maxentry) {
    size_t cap = idx->maxentry ? 2u * idx->maxentry : DEFAULT_INDEX_ENTRY_ALLOC;
    struct entry *entries = NULL;
    if (cap <= INT_MAX && cap <= SIZE_MAX / sizeof *entries)
      entries = realloc(idx->entries, cap * sizeof *entries);
    if (!entries) {
      _error("ERROR: Index too large for memory");
      exit(EXIT_FAILURE);
    }
    idx->entries = entries;
    idx->maxentry = cap;
  }
  idx->entries[idx->nentry] = (struct entry) { filepos, lineno, frag };
  idx->nentry++;
}

/* Init index structure */
void init_hindex(struct hindex * s) {
  s->filename_full   = 0;
  s->index_filename  = 0;
  s->status          = INDEX_STATUS_ABSENT;
  s->file_size       = -1;
  s->file_lines      = -1;
  s->last_file_size  = -1;
  s->last_file_lines = -1;
  s->file_mtime      = 0;
  s->index_file_size = -1;
  s->index_mtime     = 0;
  s->chunk_size      = DEFAULT_CHUNK_SIZE;
  s->snaplen         = 0;
  s->nentry          = 0;
  s->maxentry        = 0;
  s->entries         = 0;
}

/* Parse a nonnegative decimal field without accepting overflow or junk. */
static bool number(char **cursor, long long *value) {
  char *p = *cursor;
  if (*p < '0' || *p > '9') return false;
  errno = 0;
  *value = strtoll(p, cursor, 10);
  return !errno;
}

static bool read_entry(FILE *fp, struct hindex *idx, struct entry *ent,
                       long long size, long long lines) {
  char *row = NULL;
  size_t capacity = 0;
  ssize_t len = getline(&row, &capacity, fp);
  bool ok = false;
  char *p = row;
  ent->frag = NULL;
  if (len < 4 || row[len-1] != '\n' || memchr(row, 0, len)) goto done;
  row[len-1] = 0;
  if (!number(&p, &ent->filepos) || *p++ != ' ' || !number(&p, &ent->lineno)
      || ent->filepos > size || ent->lineno > lines || ent->lineno > ent->filepos)
    goto done;
  if (*p == ' ' && idx->snaplen) {
    if (strlen(++p) > (size_t)idx->snaplen) goto done;
    ent->frag = (unsigned char *)strdup(p);
    if (!ent->frag) goto done;
  } else if (*p || (idx->snaplen && ent->filepos < size)) goto done;
  ok = true;
done:
  free(row);
  return ok;
}

/* Bisect byte offsets in the text index. Align each probe forward to the
   next whole row. Keep the last checkpoint strictly before the lower bound. */
static bool lookup(FILE *fp, struct hindex *idx, long long start, char *key, int count) {
  off_t lo = ftello(fp);
  char tail[64];
  int len = snprintf(tail, sizeof tail, "%lld %lld\n", idx->file_size, idx->file_lines);
  off_t end = idx->index_file_size - len;
  char actual[64];
  if (lo < 0 || end < lo || ((end == lo) != (count == 1))
      || fseeko(fp, end - 1, SEEK_SET) || fgetc(fp) != '\n'
      || fread(actual, 1, len, fp) != (size_t)len || memcmp(actual, tail, len))
    return false;
  off_t hi = end;
  while ((start > 0 || key) && lo < hi) {
    off_t mid = lo + (hi - lo) / 2;
    if (fseeko(fp, mid - 1, SEEK_SET)) return false;
    int c;
    while ((c = fgetc(fp)) != '\n') if (c == EOF) return false;
    off_t at = ftello(fp);
    if (at < 0) return false;
    if (at >= end) {
      hi = mid;
      continue;
    }
    struct entry ent;
    if (!read_entry(fp, idx, &ent, idx->file_size, idx->file_lines)) return false;
    bool before = key ? ent.frag && strncmp((char *)ent.frag, key, strlen((char *)ent.frag)) < 0 : ent.lineno < start;
    if (before) {
      _reset_entries(idx);
      _append_index_entry(idx, ent.filepos, ent.lineno, ent.frag);
      lo = ftello(fp);
      if (lo < 0) return false;
    } else {
      free(ent.frag);
      hi = mid;
    }
  }
  return true;
}

static bool get_index_info_ex(char *filename, char *index, struct hindex *idx,
                              bool skip, bool query, long long start, char *key) {
  init_hindex(idx);
  idx->filename_full = filename;
  idx->index_filename = index;
  struct stat *src = &idx->source;
  if (strchr(filename, '\n')) return _error("ERROR: Newline in data filename");
  if (stat(filename, src)) return _error(strerror(errno));
  idx->file_size = src->st_size;
  idx->file_mtime = src->st_mtime + src->st_mtim.tv_nsec / 1e9L;
  FILE *fp = fopen(index, "rb");
  if (!fp) {
    if (errno == ENOENT) return true;
    return _error(strerror(errno));
  }
  struct stat st;
  char line[BUFSIZE];
  if (fstat(fileno(fp), &st) || !S_ISREG(st.st_mode)) goto bad;
  idx->index_file_size = st.st_size;
  idx->index_mtime = st.st_mtime + st.st_mtim.tv_nsec / 1e9L;
  if (!fgets(line, sizeof line, fp) || !strchr(line, '\n')) goto bad;
  _strip_nl(line);
  if (strcmp(filename, line)) {
    fclose(fp);
    return _error("ERROR: Index filename does not match data file");
  }
  if (!fgets(line, sizeof line, fp) || !strchr(line, '\n')) goto bad;
  char *p;
  errno = 0;
  long double mtime = strtold(line, &p);
  if (p == line || errno || !isfinite(mtime)) goto bad;
  long long fields[5];
  for (int i = 0; i < 5; ++i)
    if (*p++ != ' ' || !number(&p, &fields[i])) goto bad;
  long long size = fields[0], lines = fields[1], count = fields[4];
  if ((lines == 0) != (size == 0) || lines > size || !fields[2] || fields[2] > LONG_MAX || fields[3] >= fields[2]
      || fields[3] > MAX_SNAPLEN || !count || count > INT_MAX || count > st.st_size / 4)
    goto bad;
  idx->chunk_size = fields[2];
  idx->snaplen = fields[3];
  idx->last_file_size = size;
  idx->last_file_lines = lines;
  /* Older six-field headers cannot establish source identity. */
  bool legacy = *p == '\n';
  uintmax_t identity[4] = {0};
  if (!legacy) {
    for (int i = 0; i < 4; ++i) {
      if (*p++ != ' ' || *p < '0' || *p > '9') goto bad;
      errno = 0;
      identity[i] = strtoumax(p, &p, 10);
      if (errno) goto bad;
    }
    if (*p != '\n' || identity[3] >= 1000000000) goto bad;
  }
  bool same = !legacy && identity[0] == src->st_dev && identity[1] == src->st_ino;
  bool fresh = same && size == idx->file_size
               && identity[2] == (uintmax_t)src->st_ctim.tv_sec
               && identity[3] == (uintmax_t)src->st_ctim.tv_nsec
               && fabsl(mtime - idx->file_mtime) < 0.000001L;
  if (skip || !same || size > idx->file_size || (size == idx->file_size && !fresh)) {
    idx->status = INDEX_STATUS_INVALID;
    if (!legacy || skip) goto done;
  } else if (fresh) {
    idx->status = INDEX_STATUS_FRESH;
    idx->file_lines = lines;
    if (query) {
      if (!lookup(fp, idx, start, key, count)) goto bad;
      goto done;
    }
  } else idx->status = INDEX_STATUS_STALE;

  for (int i = 0; i < count; i++) {
    struct entry ent;
    if (!read_entry(fp, idx, &ent, size, lines)) goto bad;
    if ((i && (ent.filepos <= idx->entries[i-1].filepos || ent.lineno <= idx->entries[i-1].lineno))
        || ((i+1 == count) != (ent.filepos == size && ent.lineno == lines))) {
      free(ent.frag);
      goto bad;
    }
    _append_index_entry(idx, ent.filepos, ent.lineno, ent.frag);
  }
  if (fgetc(fp) != EOF || ferror(fp)) goto bad;
  if (legacy) _reset_entries(idx);
  else if (!fresh) reset_entry(&idx->entries[--idx->nentry]);
done:
  fclose(fp);
  return true;
bad:
  fclose(fp);
  _reset_entries(idx);
  fprintf(stderr, "ERROR: Invalid index file \"%s\"\n", index);
  return false;
}

bool get_index_info(char *filename, char *index, struct hindex *idx) {
  return get_index_info_ex(filename, index, idx, false, false, 0, NULL);
}

/* Keep only a block and two prefixes, even for lines spanning many blocks. */
static bool scan(FILE *fp, struct hindex *idx, bool quiet, long long *position, long long *lines) {
  const size_t block = 1 << 20;
  size_t snap = idx->snaplen, used = 0;
  unsigned char *data = malloc(block);
  char *cur = malloc(snap + 1), *prev = malloc(snap + 1);
  bool ok = false, have_prev = false, partial = false;
  if (!data || !cur || !prev) goto fail;
  if (idx->nentry) {
    struct entry last = idx->entries[idx->nentry - 1];
    if (fseeko(fp, last.filepos, SEEK_SET)) goto fail;
    *position = last.filepos;
    *lines = last.lineno;
    if (snap && last.frag) {
      memcpy(prev, last.frag, strlen((char *)last.frag) + 1);
      have_prev = true;
    }
  }
  long long checkpoint = *position, reported = *position;
  size_t n;
  while ((n = fread(data, 1, block, fp))) {
    unsigned char *p = data, *end = data + n;
    while (p < end) {
      unsigned char *nl = memchr(p, '\n', end - p);
      size_t span = (nl ? nl : end) - p;
      if (used < snap) {
        size_t take = span < snap - used ? span : snap - used;
        if (memchr(p, 0, take)) {
          _error("ERROR: NUL in -P prefix");
          goto done;
        }
        memcpy(cur + used, p, take);
        used += take;
      }
      p += span + (nl != NULL);
      *position += span + (nl != NULL);
      if (!nl) break;
      ++*lines;
      if (snap) {
        cur[used] = 0;
        if (have_prev && strcmp(cur, prev) < 0) goto unordered;
        char *tmp = prev;
        prev = cur;
        cur = tmp;
        have_prev = true;
        used = 0;
      }
      if (*position - checkpoint >= idx->chunk_size && *position < idx->file_size) {
        unsigned char *frag = snap ? (unsigned char *)strdup(prev) : NULL;
        if (snap && !frag) goto fail;
        _append_index_entry(idx, *position, *lines, frag);
        checkpoint = *position;
      }
    }
    if (!quiet && *position - reported >= INDEX_PROGRESS_INTERVAL) {
      if (idx->file_size > 0)
        fprintf(stderr, "%5.1f%% ", 100.0 * *position / idx->file_size);
      fprintf(stderr, "Indexed %lld / %lld bytes of \"%s\"\n", *position, idx->file_size, idx->filename_full);
      reported = *position;
    }
    partial = data[n-1] != '\n';
  }
  if (ferror(fp)) goto fail;
  if (partial) {
    ++*lines;
    cur[used] = 0;
    if (have_prev && strcmp(cur, prev) < 0) goto unordered;
  }
  _append_index_entry(idx, *position, *lines, NULL);
  ok = true;
  goto done;
unordered:
  fprintf(stderr, "ERROR: unordered data in \"%s\" at line %lld (-P %zu)\n", idx->filename_full, *lines, snap);
  goto done;
fail:
  _error(strerror(errno));
done:
  free(data);
  free(cur);
  free(prev);
  return ok;
}

/* Check, build or freshen an index file */
bool index_file(struct hindex * idx, char * filename, char * index_filename, long chunk_size, long snaplen, bool quiet, bool verbose, bool force, bool dryrun, bool for_content_search, long long start, char *key) {
  char buf[BUFSIZE], bytes_disp[64], last_bytes_disp[64], lines_disp[64];

  /* Get current index info (skip parsing old entries on -f rebuild unless verbose) */
  bool success = get_index_info_ex(filename, index_filename, idx, force && !verbose, !force, start, key);
  if ( !success )
    return false;
  bool exists = idx->status != INDEX_STATUS_ABSENT;

  /* Report newly indexed file */
  if ( !exists ) {
    if ( for_content_search  && ! snaplen )
      return _error("ERROR: Need to specify -P <snaplen> for new index when using -G or -L");
    if ( !quiet ) {
      char * action = dryrun ? "Would create" : "Creating";
      snprintf(buf, sizeof buf, "%s new index \"%s\" on \"%s\" %s bytes .. please wait ... (-q to suppress)", action, index_filename, filename, _out_size(idx->file_size, 0));
      _error(buf);
    }
  }

  /* Report status */
  if (verbose) {
    if (idx->status == INDEX_STATUS_ABSENT) {
      snprintf(buf, sizeof buf, "Index \"%s\" on \"%s\" not found", index_filename, filename);
      _error(buf);
    }
    else if (idx->status == INDEX_STATUS_FRESH) {
      snprintf(bytes_disp, sizeof bytes_disp, "%s", _out_size(idx->file_size, 0));
      snprintf(lines_disp, sizeof lines_disp, "%s", _out_size(idx->file_lines, 0));
      snprintf(buf, sizeof buf, "Index \"%s\" on \"%s\" is up to date, %s bytes / %s lines", index_filename, filename, bytes_disp, lines_disp);
      _error(buf);
    }
    else if (idx->status == INDEX_STATUS_INVALID) {
      snprintf(buf, sizeof buf, "Index \"%s\" on \"%s\" requires a rebuild", index_filename, filename);
      _error(buf);
    }
    else if (idx->status == INDEX_STATUS_STALE) {
      snprintf(bytes_disp, sizeof bytes_disp, "%s", _out_size(idx->file_size, 0));
      snprintf(last_bytes_disp, sizeof last_bytes_disp, "%s", _out_size(idx->last_file_size, 0));
      snprintf(lines_disp, sizeof lines_disp, "%s", _out_size(idx->last_file_lines, 0));
      snprintf(buf, sizeof buf, "Index \"%s\" on \"%s\" was made on older file %s bytes / %s lines < current size %s bytes ... appending index ...", index_filename, filename, last_bytes_disp, lines_disp, bytes_disp);
      _error(buf);
    }
    if (force && exists && idx->chunk_size && idx->chunk_size != chunk_size) {
      snprintf(buf, sizeof buf, "Note: Chunk size for index \"%s\" on \"%s\" changed from %ld to %ld", index_filename, filename, idx->chunk_size, chunk_size);
      _error(buf);
    }
    if (force && exists && idx->snaplen && idx->snaplen != snaplen) {
      snprintf(buf, sizeof buf, "Note: Snap len for index \"%s\" on \"%s\" changed from %ld to %ld", index_filename, filename, idx->snaplen, snaplen);
      _error(buf);
    }
  }

  /* Preserve existing chunk_size and snaplen when rebuilding automatically */
  long use_chunk_size = chunk_size;
  long use_snaplen = snaplen;
  if (!force && exists) {
    if ( idx->chunk_size > 0 )
      use_chunk_size = idx->chunk_size;
    if ( idx->snaplen >= 0 )
      use_snaplen = idx->snaplen;
  }
  idx->chunk_size = use_chunk_size;
  idx->snaplen = use_snaplen;

  if (for_content_search && !use_snaplen)
    return _error("ERROR: Content search requires an index built with -P/--snaplen");

  /* Reset entries if force-rebuild */
  if ( force ) {
    _reset_entries(idx);
    if ( ! quiet ) {
      snprintf(buf, sizeof buf, "Option -f given, forcing rebuild of index \"%s\" on \"%s\" %s bytes (-q to suppress)", index_filename, filename, _out_size(idx->file_size, 0));
      _error(buf);
    }
  }
  else if ( idx->status == INDEX_STATUS_FRESH )
    /* Nothing to do if index is up to date */
    return true;

  /* Fast O(1) dry-run estimate without scanning the entire file */
  if ( dryrun ) {
    long long base_pos = (!force && idx->nentry) ? idx->entries[idx->nentry - 1].filepos : 0;
    long long remaining = idx->file_size > base_pos ? (idx->file_size - base_pos) : 0;
    long long est_new = remaining > 0 ? 1 + (remaining - 1) / use_chunk_size : (idx->file_size == 0 ? 1 : 0);
    long long est_total = (!force ? idx->nentry : 0) + est_new;
    char * action = exists ? "refresh" : "create";
    snprintf(buf, sizeof buf, "Would %s index \"%s\" with ~%lld entries\n", action, idx->index_filename, est_total);
    _error(buf);
    return true;
  }

  /* Write new or appended entries */
  FILE * src_fp = fopen(filename, "rb");
  if ( ! src_fp ) {
    snprintf(buf, sizeof buf, "ERROR: Cannot read data file \"%s\":", filename);
    _error(buf);
    return _error(strerror(errno));
  }

  long long line_start = 0, lineno = 0;
  bool scanned = scan(src_fp, idx, quiet, &line_start, &lineno);
  fclose(src_fp);
  if (!scanned) return false;
  idx->file_lines = lineno;

  /* Error if file shrank while we were indexing it */
  if ( line_start < idx->file_size ) {
    snprintf(bytes_disp, sizeof bytes_disp, "%s", _out_size(idx->file_size, 0));
    snprintf(last_bytes_disp, sizeof last_bytes_disp, "%s", _out_size(line_start, 0));
    snprintf(buf, sizeof buf, "ERROR: File \"%s\" was originally %s bytes but shrank to %s while indexing it", filename, bytes_disp, last_bytes_disp);
    return _error(buf);
  }
  if ( line_start > idx->file_size ) {
    if ( verbose ) {
      snprintf(bytes_disp, sizeof bytes_disp, "%s", _out_size(idx->file_size, 0));
      snprintf(last_bytes_disp, sizeof last_bytes_disp, "%s", _out_size(line_start, 0));
      snprintf(buf, sizeof buf, "Warning: File \"%s\" grew from %s to at least %s bytes while indexing it", filename, bytes_disp, last_bytes_disp);
      _error(buf);
    }
  }
  /* Store the updated amount of data indexed */
  idx->file_size = line_start;

  /* Publish only a fully closed index. The temporary file is a sibling. */
  char temp[BUFSIZE];
  if (snprintf(temp, sizeof temp, "%s.XXXXXX", index_filename) >= (int)sizeof temp)
    return _error("ERROR: Index path too long");
  int fd = mkstemp(temp);
  if (fd < 0) return _error(strerror(errno));
  FILE *idx_fp = fdopen(fd, "wb");
  if (!idx_fp) {
    close(fd);
    unlink(temp);
    return _error("ERROR: Could not open temporary index");
  }
  struct stat *src = &idx->source;
  fprintf(idx_fp, "%s\n%.6Lf %lld %lld %ld %ld %d %ju %ju %jd %ld\n",
          filename, idx->file_mtime, idx->file_size, lineno, use_chunk_size, use_snaplen,
          idx->nentry, (uintmax_t)src->st_dev, (uintmax_t)src->st_ino,
          (intmax_t)src->st_ctim.tv_sec, src->st_ctim.tv_nsec);
  for (int i = 0; i < idx->nentry; ++i) {
    struct entry ent = idx->entries[i];
    fprintf(idx_fp, "%lld %lld", ent.filepos, ent.lineno);
    if (ent.frag) fprintf(idx_fp, " %s", ent.frag);
    fputc('\n', idx_fp);
  }
  bool failed = ferror(idx_fp);
  if (fclose(idx_fp) || failed || rename(temp, index_filename)) {
    int saved = errno;
    unlink(temp);
    fprintf(stderr, "ERROR: Cannot publish index \"%s\": %s\n", index_filename, strerror(saved));
    return false;
  }

  if ( verbose ) {
    char * action = idx->status == INDEX_STATUS_STALE ? "updated" : "created";
    snprintf(bytes_disp, sizeof bytes_disp, "%s", _out_size(line_start, 0));
    snprintf(lines_disp, sizeof lines_disp, "%s", _out_size(lineno, 0));
    snprintf(buf, sizeof buf, "Index \"%s\" %s on \"%s\" %s bytes / %s lines", index_filename, action, filename, bytes_disp, lines_disp);
    _error(buf);
  }

  /* Update index fields fields */
  _get_file_size_mtime(index_filename, &idx->index_file_size,  &idx->index_mtime);
  idx->status = INDEX_STATUS_FRESH;

  return true;
}

/* Search the file for lines */
bool search_file(struct hindex * idx, char * output_file, long long start, long long end, char * greater_than, char * less_than, long long count, bool line_number, bool verbose) {

  char buf[BUFSIZE], buf2[64], buf3[64];

  /* Handle zero count case */
  if ( count == 0 )
    return true;

  /* Check non-overlapping ranges */
  if ( start > 0 && end > 0 && start > end )
    return true;
  if ( greater_than && less_than && strcmp(greater_than, less_than) > 0 )
    return true;

  /* Check if start is beyond the end of data */
  if ( start > 0 && start > idx->file_lines && verbose ) {
    snprintf(buf2, sizeof buf2, "%s", _out_size(start, 0));
    snprintf(buf3, sizeof buf3, "%s", _out_size(idx->file_lines, 0));
    snprintf(buf, sizeof buf, "Start line %s > %s lines in file \"%s\" ... nothing will be output", buf2, buf3, idx->filename_full);
    _error(buf);
  }

  /* Starting offset and current line */
  long long line_start = 0;
  long long lineno = 0;

  /* Seek to offset of start line number (binary search) */
  if ( start > 0 && idx->nentry > 0 ) {
    int lo = 0, hi = idx->nentry;
    while ( lo < hi ) {
      int mid = lo + (hi - lo) / 2;
      if ( start <= idx->entries[mid].lineno )
        hi = mid;
      else
        lo = mid + 1;
    }
    if ( lo > 0 ) {
      line_start = idx->entries[lo - 1].filepos;
      lineno = idx->entries[lo - 1].lineno;
    }
  }

  /* Content search (-G or -L) requires an index built with -P/--snaplen */
  if ( (greater_than || less_than) && idx->snaplen <= 0 ) {
    snprintf(buf, sizeof buf, "ERROR: -G/-L given, but \"%s\" does not appear to have been indexed with -P/--snaplen", idx->index_filename);
    return _error(buf);
  }

  /* Seek to offset of start of content range (binary search) */
  if ( greater_than && idx->nentry > 0 ) {
    int ngreater = strlen((char *)greater_than);
    int lo = 0, hi = idx->nentry;
    while ( lo < hi ) {
      int mid = lo + (hi - lo) / 2;
      struct entry ent = idx->entries[mid];
      int ncmp = ent.frag ? _min_of(ngreater, strlen((char *)ent.frag)) : ngreater;
      if ( ! ent.frag || strncmp((char *)greater_than, (char *)ent.frag, ncmp) <= 0 )
        hi = mid;
      else
        lo = mid + 1;
    }
    if ( lo > 0 ) {
      line_start = idx->entries[lo - 1].filepos;
      lineno = idx->entries[lo - 1].lineno;
    }
  }

  /* Open source for read */
  FILE * src_fp = fopen(idx->filename_full, "rb");
  if ( ! src_fp ) {
    snprintf(buf, sizeof buf, "Cannot read data file \"%s\":", idx->filename_full);
    _error(buf);
    return _error(strerror(errno));
  }

  /* Read lines from file */
  long long noutput = 0;
  FILE * out_fp = 0;
  bool close_out = false;
  if ( output_file && strcmp(output_file, "-") != 0 ) {
    out_fp = fopen(output_file, "wb");
    if ( ! out_fp ) {
      fclose(src_fp);
      snprintf(buf, sizeof buf, "Cannot write output file \"%s\":", output_file);
      _error(buf);
      return _error(strerror(errno));
    }
    close_out = true;
  }
  else
    out_fp = stdout;

  /* Go to initial position */
  if ( line_start ) {
    int seek_error = fseeko(src_fp, line_start, SEEK_SET);
    if ( seek_error ) {
      snprintf(buf, sizeof buf, "Error seeking to position %lld in file \"%s\":", line_start, idx->filename_full);
      _error(buf);
      fclose(src_fp);
      if ( close_out ) fclose(out_fp);
      return false;
    }
  }

  char *line = NULL;
  size_t capacity = 0;
  /* Copy out lines until limit reached */
  int nless_than = less_than ? strlen(less_than) : 0;
  while ( true ) {

    /* Truncate by end line */
    if ( end > 0 && lineno >= end )
      break;

    /* Truncate based on count */
    if ( count >= 0 && noutput >= count )
      break;

    /* Read and copy out line */
    ssize_t nread = getline(&line, &capacity, src_fp);
    if (nread < 0) break;

    /* Truncate based on max content filter */
    if ( less_than && strncmp(line, less_than, nless_than) > 0 )
      break;

    lineno += 1;

    /* Skip if not yet reached start line */
    if ( start > 0 && lineno < start )
      continue;

    /* Skip if not yet reached the min content filter */
    if ( greater_than && strcmp(line, greater_than) < 0 )
      continue;

    /* Output line */
    if ( line_number )
      fprintf(out_fp, "%s: ", _out_size(lineno, 0));

    long nwrote = fwrite(line, 1, nread, out_fp);
    if ( nwrote != nread ) {
      free(line);
      if ( errno == EPIPE ) {
        fclose(src_fp);
        if ( close_out ) fclose(out_fp);
        return true;
      }
      snprintf(buf, sizeof buf, "Error: wrote %ld != %ld bytes to output \"%s\":", nwrote, nread, output_file);
      _error(buf);
      fclose(src_fp);
      if ( close_out ) fclose(out_fp);
      return false;
    }

    noutput += 1;
  }

  free(line);
  bool ok = !ferror(src_fp);
  fclose(src_fp);
  if (close_out && fclose(out_fp)) ok = false;
  return ok;
}

/* Show index info */
void print_index_info(struct hindex * idx, bool verbose) {
  int LEN = 15;
  char pos_buf[BUFSIZE], lines_buf[BUFSIZE];
  _out_line("Data file", idx->filename_full);
  _out_line("File modified", _out_tm(idx->file_mtime));
  _out_line("Index file", idx->index_filename);
  if ( idx->index_mtime > 0 )
    _out_line("Index modified", _out_tm(idx->index_mtime));
  _out_line("Index status", INDEX_STATUS_NAME[idx->status]);
  _out_line("File size", _out_size(idx->file_size, LEN));
  if ( idx->index_file_size > 0 )
    _out_line("Index file size", _out_size(idx->index_file_size, LEN));
  if( idx->chunk_size > 0 )
    _out_line("Index chunk size", _out_size(idx->chunk_size, LEN));
  if( idx->snaplen > 0 )
    _out_line("Index snap len", _out_size(idx->snaplen, LEN));
  if( idx->file_lines >= 0 )
    _out_line("File lines", _out_size(idx->file_lines, LEN));

  if ( idx->status != INDEX_STATUS_FRESH ) {
    if ( idx->last_file_size >= 0 )
      _out_line("Previous size", _out_size(idx->last_file_size, LEN));
    if ( idx->last_file_lines >= 0 )
      _out_line("Previous lines", _out_size(idx->last_file_lines, LEN));
  }
  if ( idx->status == INDEX_STATUS_ABSENT || idx->status == INDEX_STATUS_INVALID )
        return;
  _out_line("No. entries", _out_size(idx->nentry, LEN));

  if ( verbose ) {
    bool output_header = false;
    int i;
    for ( i = 0; i < idx->nentry; i++ ) {
      struct entry ent = idx->entries[i];
      if ( ! output_header ) {
        char * content_col = ent.frag ? "  Content" : "";
        printf(" Entry   File position     Line number%s\n", content_col);
        content_col = ent.frag ? "  ----------" : "";
        printf("------  --------------  --------------%s\n", content_col);
        output_header = true;
      }
      snprintf(pos_buf, sizeof pos_buf, "%s", _out_size(ent.filepos, LEN));
      snprintf(lines_buf, sizeof lines_buf, "%s", _out_size(ent.lineno + 1, LEN));
      printf("%s %s %s", _out_size(i+1, 6), pos_buf, lines_buf);
      if ( ent.frag )
        printf("  %s", ent.frag);
      printf("\n");
    }
  }
}

/* Main driver */
int main2(int argc, char *argv[]) {

  static char buf[BUFSIZE];
  struct stat statinfo;

  /* Arg values */
  bool            arg_build_only   = false;
  bool            arg_list         = false;
  bool            arg_delete       = false;
  bool            arg_dry_run      = false;
  long long       arg_start        = 0;
  long long       arg_end          = 0;
  char *          arg_greater_than = 0;
  char *          arg_less_than    = 0;
  long long       arg_count        = -1;
  char *          arg_output       = 0;
  bool            arg_line_number  = false;
  bool            arg_quiet        = false;
  bool            arg_verbose      = false;
  bool            arg_force        = false;
  long            arg_snaplen      = 0;
  long            arg_chunk_size   = DEFAULT_CHUNK_SIZE;
  char *          arg_index_file   = 0;
  char *          arg_index_dir    = 0;
  bool            arg_hidden       = false;
  bool            arg_fullname     = false;

  /* Parse options */
  char * OPTS = "hblxdS:E:G:L:N:o:nqvfP:C:i:D:HF";
  int c = 0;
  bool valid = false;
  while ((c = getopt(argc, argv, OPTS)) != -1) {
    switch(c) {
    case '?':  /* Bad option char (will print message to stderr) */
      return usage_error(0);
    case 'h':  /* -h          Show help message and exit */
      return usage_error(0);
    case 'b':  /* -b          Build index(es) only on FILE(s), no output */
      arg_build_only = true;
      break;
    case 'l':  /* -l          Just list info for FILE(s), more with -v */
      arg_list = true;
      break;
    case 'x':  /* -x          Delete index file if it exists */
      arg_delete = true;
      break;
    case 'd':  /* -d          Dry run: only show what would do */
      arg_dry_run = true;
      break;
    case 'S':  /* -S LINENO   Line-number search: start at source line LINENO */
      arg_start = _convert_ll(optarg, &valid);
      if (!valid || arg_start < 1 ) {
        snprintf(buf, sizeof buf, "Value %lld for -S (start line) must be positive", arg_start);
        return usage_error(buf);
      }
      break;
    case 'E':  /* -E LINENO   Line-number search: end at source line LINENO */
      arg_end = _convert_ll(optarg, &valid);
      if (!valid || arg_end < 1 ) {
        snprintf(buf, sizeof buf, "Value %lld for -E (end line) must be positive", arg_end);
        return usage_error(buf);
      }
      break;
    case 'G':  /* -G MINVAL   Content search for lines >= MINVAL in sorted file (see -P) */
      arg_greater_than = optarg;
      break;
    case 'L':  /* -L MAXVAL   Content search for lines <= MAXVAL in sorted file (see -P */
      arg_less_than = optarg;
      break;
    case 'N':  /* -N LINES    Limit output to at most LINES lines */
      arg_count= _convert_ll(optarg, &valid);
      if (! valid) {
        snprintf(buf, sizeof buf, "Invalid arg for -N (count): \"%s\" ... should be non-negative integer", optarg);
        return usage_error(buf);
      }
      if (arg_count < 0) {
        snprintf(buf, sizeof buf, "Value %lld for -N (output line count) should be non-negative integer", arg_count);
        return usage_error(buf);
      }
      break;
    case 'o':  /* -o FILE     Output to FILE instead of default stdout [stdout] */
      arg_output = optarg;
      break;
    case 'n':  /* -n          Include original line number in output */
      arg_line_number = true;
      break;
    case 'q':  /* -q          Limit messages to a minium */
      arg_quiet = true;
      break;
    case 'v':  /* -v          More verbose output when indexing, listing or searching */
      arg_verbose = true;
      break;
    case 'f':  /* -f          Force (re-)build of index */
      arg_force = true;
      break;
    case 'P':  /* -P BYTES    Capture leading BYTES bytes of each line for content search */
      arg_snaplen = _convert_ll(optarg, &valid);
      if (!valid || arg_snaplen > MAX_SNAPLEN || arg_snaplen <= 0) {
        snprintf(buf, sizeof buf, "Value %ld for -P (snap length) must be between 1 and %ld", arg_snaplen, MAX_SNAPLEN);
        return usage_error(buf);
      }
      break;
    case 'C':  /* -C BYTES    Create index entries every BYTES bytes */
      arg_chunk_size = _convert_ll(optarg, &valid);
      if (!valid || arg_chunk_size <= 0) {
        snprintf(buf, sizeof buf, "Value %ld for -C (chunk size) should be positive integer", arg_chunk_size);
        return usage_error(buf);
      }
      break;
    case 'i':  /* -i INDEX    Use explicit index file INDEX (else generate) */
      arg_index_file = optarg;
      break;
    case 'D':  /* -D DIR      Store indexes in DIR, "." means use dir of file */
      arg_index_dir = optarg;
      break;
    case 'H':  /* -H          Prefix index files with dot (.) to make them hidden */
      arg_hidden = true;
      break;
    case 'F':  /* -F          Use base name of file + ".hindex" for index name instead of hash */
      arg_fullname = true;
      break;
    default:
      /* If here, we did not specify the getopt() string consistently */
      snprintf(buf, sizeof buf, "INTERNAL ERROR: Unhandled option \"-%c\"", c);
      return usage_error(buf);
    }
  }

  int nfile = argc <= optind ? 0 : argc - optind;
  if (! nfile)
    return usage_error("Must supply at least one file name");
  if (nfile > 1 && arg_index_file) {
    snprintf(buf, sizeof buf, "Can only specify explicit index file with -i when indexing a single file, not %d", nfile);
    return usage_error(buf);
  }

  /* Can't both search and list */
  bool search_opt_given = arg_start > 0 || arg_end > 0 || arg_greater_than || arg_less_than || arg_count >= 0;
  if ( arg_list && search_opt_given )
    return usage_error("Cannot list with -l and also use search option(s) -SEGLN");
  /* Can't search, list or build with delete */
  if ( arg_delete ) {
    if (search_opt_given)
      return usage_error("Cannot delete index with -x and also use search option(s) -SEGLN");
    if (arg_list || arg_build_only)
      return usage_error("Cannot mix -x (delete) with -l (list) or -b (build only)");
  }

  /* Imply build_only if multiple files and no search options given */
  bool build_only = arg_build_only;
  if (nfile > 1) {
    if (search_opt_given) {
      snprintf(buf, sizeof buf, "Search options -SEGLN not compatible with multiple files (%d)", nfile);
      return usage_error(buf);
    }
    else if (! build_only) {
      /* Report that we implied -b */
      if (arg_verbose) {
        snprintf(buf, sizeof buf, "[Building indexes only since multiple files (%d) given]", nfile);
        _error(buf);
      }
      build_only = true;
    }
  }

  /* Check content search options */
  if ((arg_greater_than || arg_less_than) && arg_snaplen > 0 && arg_verbose) {
    if (arg_greater_than && strlen(arg_greater_than) > (size_t)arg_snaplen) {
      snprintf(buf, sizeof buf, "-G (greater than) value \"%s\" longer than snaplen of %ld", arg_greater_than, arg_snaplen);
      _error(buf);
    }
    if (arg_less_than && strlen(arg_less_than) > (size_t)arg_snaplen) {
      snprintf(buf, sizeof buf, "-L (less than) value \"%s\" longer than snaplen of %ld", arg_less_than, arg_snaplen);
      _error(buf);
    }
  }

  /* Warn if inconsistent range and max count */
  if (arg_verbose && arg_start > 0 && arg_end > 0 && arg_count >= 0) {
    long long start_end_range = arg_end - arg_start + 1;
    if (arg_count > start_end_range) {
      snprintf(buf, sizeof buf, "Warning: line count implied by -S (start) and -E (end) of %lld will override max -N %lld", start_end_range, arg_count);
      _error(buf);
    }
    else if (arg_count < start_end_range) {
      snprintf(buf, sizeof buf, "Warning: max -N (count) %lld will override line count implied by -S (start) and -E (end) of %lld", arg_count, start_end_range);
      _error(buf);
    }
  }

  /* Check search by line number or content, but not both */
  if ((arg_start > 0 || arg_end > 0) && (arg_greater_than || arg_less_than))
    return usage_error("Cannot search by both line number (-SE) and content (-GL)");

  /* Check index build options */
  char * index_dir = arg_index_dir ? arg_index_dir : DEFAULT_INDEX_DIR;
  if ( 0 != strcmp(index_dir, ".")) {
    if (stat(index_dir, &statinfo) || !S_ISDIR(statinfo.st_mode)) {
      snprintf(buf, sizeof buf, "Index directory \"%s\" not found or not a directory", index_dir);
      return usage_error(buf);
    }
    if ( arg_fullname && arg_index_dir ) {
      snprintf(buf, sizeof buf, "Cannot store derived-named indexes with -F (full name) in directory \"%s\" ... only -D of \".\" (same as file) may be used.", arg_index_dir);
      return usage_error(buf);
    }
  }
  if ( arg_fullname && ! arg_index_dir ) {
    index_dir = ".";
    if ( arg_verbose )
      _error("-F/--full-name given, presuming -D/--index-dir . (indexes in same directory as files)");
  }
  if ( arg_snaplen > 0 && arg_snaplen >= arg_chunk_size ) {
    snprintf(buf, sizeof buf, "Snap len given with -P %ld must be less than chunk size given with -C %ld", arg_snaplen, arg_chunk_size);
    return usage_error(buf);
  }

  /* Check search range options are sensible and warn if not */
  if (!arg_quiet) {
    if (arg_count == 0)
      _error("Warning: -N of 0 given ... no lines will be output.  Use -q (quiet) to suppress this message");
    if (arg_end > 0 && arg_start > 0 && arg_end < arg_start) {
      snprintf(buf, sizeof buf, "Warning: -E (end) of %lld precedes -S (start) of %lld ... no lines will be output.  Use -q (quiet) to suppress this message", arg_end, arg_start);
      _error(buf);
    }
    if (arg_greater_than && arg_less_than && strcmp(arg_greater_than, arg_less_than) > 0) {
      snprintf(buf, sizeof buf, "Warning: -L (less than) of \"%s\" precedes -G (greater than) of \"%s\" ... no lines will be output.  Use -q (quiet) to suppress this message", arg_less_than, arg_greater_than);
      _error(buf);
    }
  }

  /*** PROCESS FILES ***/

  if (arg_dry_run && !arg_quiet)
    _error("DRY RUN MODE ... will not touch any files");

  bool success = true;
  for( ; optind < argc ; optind++) {

    char * filename = argv[optind];
    char * filename_full = realpath(filename, 0);
    if (!filename_full) {
      snprintf(buf, sizeof buf, "Cannot resolve full path of data file \"%s\": %s", filename, strerror(errno));
      return _error(buf);
    }
    if  (access(filename_full, R_OK) != 0) {
      snprintf(buf, sizeof buf, "File \"%s\" not readable: %s", filename_full, strerror(errno));
      return _error(buf);
    }
    if (stat(filename_full, &statinfo) || !S_ISREG(statinfo.st_mode)) {
      snprintf(buf, sizeof buf, "Not a regular file that can be indexed: \"%s\"", filename_full);
      return _error(buf);
    }

    /* Get the index file to delete, build, list ... */
    char * index_filename = arg_index_file;
    if (!index_filename) {
      index_filename = get_index_filename(filename_full, index_dir, arg_hidden, arg_fullname);
      if (!index_filename) {
        snprintf(buf, sizeof buf, "Problems indexing \"%s\"", filename);
        return _error(buf);
      }
    }

    /* Check delete */
    if (arg_delete) {
      char * action = 0;
      if  (access(index_filename, F_OK) == 0) {
        /* File exists for delete */
        if (arg_dry_run)
          action = "Would delete";
        else {
          if (unlink(index_filename)) {
            snprintf(buf, sizeof buf, "Could not delete \"%s\": %s", index_filename, strerror(errno));
            return _error(buf);
          }
          else
            action = "Deleted";
        }
        if (!arg_quiet) {
          snprintf(buf, sizeof buf, "%s index \"%s\" on \"%s\" (Use -q to suppress this message)", action, index_filename, filename_full);
          _error(buf);
        }
      }
      else if (arg_verbose) {
        snprintf(buf, sizeof buf, "Warning: index \"%s\" on \"%s\" not found for delete", index_filename, filename_full);
        _error(buf);
      }
      free(filename_full);
      if (!arg_index_file) free(index_filename);
      continue;
    }

    /* List info only */
    if (arg_list) {
      struct hindex idx;
      success = get_index_info(filename_full, index_filename, &idx);
      if ( !success ) {
        free(filename_full);
        if (!arg_index_file) free(index_filename);
        break;
      }
      print_index_info(&idx, arg_verbose);
      free(filename_full);
      if (!arg_index_file) free(index_filename);
      _reset_entries(&idx);
      continue;
    }

    /* Check or create the index */
    struct hindex idx;
    bool for_content_search = arg_greater_than || arg_less_than;
    success = index_file(&idx, filename_full, index_filename, arg_chunk_size, arg_snaplen, arg_quiet, arg_verbose, arg_force, arg_dry_run, for_content_search, arg_start, (char *)arg_greater_than);
    if (!success) {
      free(filename_full);
      if (!arg_index_file) free(index_filename);
      _reset_entries(&idx);
      break;
    }

    /* Nothing to do if just indexing or dry run */
    if ( build_only || arg_dry_run ) {
      free(filename_full);
      if (!arg_index_file) free(index_filename);
      _reset_entries(&idx);
      continue;
    }

    /* Search the file for lines */
    success = search_file(&idx, arg_output, arg_start, arg_end, arg_greater_than, arg_less_than, arg_count, arg_line_number, arg_verbose);
    free(filename_full);
    if (!arg_index_file) free(index_filename);
    _reset_entries(&idx);
    if ( ! success )
      break;
  }

  return success;
}

int main(int argc, char *argv[]) {
  return main2(argc, argv) ? 0 : 1;
}

