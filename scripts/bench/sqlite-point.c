// SQLite counterpart to BenchmarkNativeSQLRows, 65536 integer-key rows.
#include <errno.h>
#include <fcntl.h>
#include <sqlite3.h>
#include <stdio.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

enum { rows = 65536, batch = 64 };

static void check(int rc) {
    if (rc != SQLITE_OK) {
        fprintf(stderr, "SQLite error %d: %s\n", rc, sqlite3_errstr(rc));
        exit(1);
    }
}

static double now_ns(void) {
    struct timespec t;
    if (clock_gettime(CLOCK_MONOTONIC, &t)) abort();
    return t.tv_sec * 1e9 + t.tv_nsec;
}

static int cache_used(sqlite3 *db) {
    int used, ignored;
    check(sqlite3_db_status(db, SQLITE_DBSTATUS_CACHE_USED, &used, &ignored, 0));
    return used;
}

static void run(int file, int indexed) {
    char dir[] = "/tmp/vibedb-sqlite-XXXXXX";
    char path[128] = ":memory:";
    if (file) {
        if (!mkdtemp(dir)) abort();
        snprintf(path, sizeof(path), "%s/scores.db", dir);
    }
    sqlite3 *db;
    check(sqlite3_open(path, &db));
    if (file)
        check(sqlite3_exec(db, "PRAGMA journal_mode=WAL;PRAGMA synchronous=FULL", NULL, NULL, NULL));
    check(sqlite3_exec(db, "CREATE TABLE scores(id INTEGER PRIMARY KEY,score INTEGER NOT NULL,"
                           "team TEXT NOT NULL)", NULL, NULL, NULL));
    if (indexed)
        check(sqlite3_exec(db, "CREATE INDEX scores_by_team ON scores(team)", NULL, NULL, NULL));

    int base = cache_used(db);
    char insert[64 + batch * 8] = "INSERT INTO scores(id,score,team) VALUES (?,?,?)";
    for (int i = 1; i < batch; i++) strcat(insert, ",(?,?,?)");
    sqlite3_stmt *p;
    check(sqlite3_prepare_v2(db, insert, -1, &p, NULL));
    const char *teams[] = {"blue", "gold", "teal", "pink"};
    for (int start = 1; start <= rows; start += batch) {
        for (int i = 0; i < batch; i++) {
            int id = start + i;
            check(sqlite3_bind_int64(p, i * 3 + 1, id));
            check(sqlite3_bind_int64(p, i * 3 + 2, id % 997));
            check(sqlite3_bind_text(p, i * 3 + 3, teams[id % 4], 4, SQLITE_STATIC));
        }
        if (sqlite3_step(p) != SQLITE_DONE || sqlite3_changes(db) != batch) abort();
        check(sqlite3_reset(p));
    }
    check(sqlite3_finalize(p));
    int delta = cache_used(db) - base;
    struct stat st = {0};
    if (file) {
        check(sqlite3_close(db));
        if (stat(path, &st)) abort();
        check(sqlite3_open(path, &db));
    }
    check(sqlite3_prepare_v2(db, "SELECT score FROM scores WHERE id=?", -1, &p, NULL));
    int id = 0, n = file ? 4 * rows : 16 * rows;
    double start = 0;
    for (int k = -rows; k < n; k++) {
        if (k == 0) start = now_ns();
        id = (id + 8190) % rows + 1;
        check(sqlite3_bind_int64(p, 1, id));
        if (sqlite3_step(p) != SQLITE_ROW || sqlite3_column_int64(p, 0) != id % 997) abort();
        check(sqlite3_reset(p));
    }
    printf("%s/%s %.2f ns/read %.2f cache-B/row %.2f KiB\n",
           file ? "file" : "memory", indexed ? "team" : "primary",
           (now_ns() - start) / n, (double)delta / rows, st.st_size / 1024.);
    check(sqlite3_finalize(p));
    check(sqlite3_close(db));
    if (file) {
        // Some SQLite builds retain WAL and SHM files after the last close.
        const char *suffix[] = {"-wal", "-shm", ""};
        for (int i = 0; i < 3; i++) {
            snprintf(path, sizeof(path), "%s/scores.db%s", dir, suffix[i]);
            if (unlink(path) && errno != ENOENT) abort();
        }
        if (rmdir(dir)) abort();
    }
}

// Match scripts/bench/dense. Each stage runs in a fresh process.
static void dense(const char *path, const char *stage) {
    if (!strcmp(stage, "idle")) return;
    enum { count = 16384 };
    static char labels[count + 1][5];
    const char *order = getenv("DENSE_SHUFFLE");
    int shuffle = order && !strcmp(order, "1");
    for (int i = 1; i <= count; i++) {
        int x = shuffle ? 1 + ((i - 1) * 10007) % count : i;
        snprintf(labels[i], 5, "%04x", x);
    }
    if (order && !strcmp(order, "random")) {
        uint32_t x = 42;
        for (int i = count; i > 1; i--) {
            x ^= x << 13;
            x ^= x >> 17;
            x ^= x << 5;
            int j = 1 + x % i;
            char tmp[5];
            memcpy(tmp, labels[i], sizeof(tmp));
            memcpy(labels[i], labels[j], sizeof(tmp));
            memcpy(labels[j], tmp, sizeof(tmp));
        }
    }
    sqlite3 *db;
    sqlite3_stmt *p;
    check(sqlite3_open(path, &db));
    int wal_fd = -1;
    if (!strcmp(stage, "queries")) {
        const char *names[] = {"range", "join", "sum"};
        const char *queries[] = {
            "SELECT score FROM scores WHERE id >= 4001 AND id < 4129",
            "SELECT b.score FROM scores AS a JOIN scores AS b ON a.id=b.id WHERE a.id >= 4001 AND a.id < 4129",
            "SELECT SUM(score) FROM scores"};
        for (int q = 0; q < 3; q++) {
            check(sqlite3_prepare_v2(db, queries[q], -1, &p, NULL));
            int want = 0;
            for (int i = q == 2 ? 1 : 4001; i <= (q == 2 ? count : 4128); i++) want += i % 997;
            double start = 0;
            const char *long_run = getenv("DENSE_LONG");
            int runs = long_run && !strcmp(long_run, "1") ? (q == 2 ? 500 : 40000) : 32;
            for (int i = -2; i < runs; i++) {
                if (!i) start = now_ns();
                int rc, rows = 0;
                sqlite3_int64 total = 0;
                while ((rc = sqlite3_step(p)) == SQLITE_ROW) {
                    total += sqlite3_column_int64(p, 0);
                    rows++;
                }
                if (rc != SQLITE_DONE || rows != (q == 2 ? 1 : 128) || total != want) abort();
                check(sqlite3_reset(p));
            }
            printf("%s %.2f ns/query\n", names[q], (now_ns() - start) / runs);
            check(sqlite3_finalize(p));
        }
    } else if (!strcmp(stage, "read")) {
        const char *queries[] = {"SELECT score FROM scores WHERE id=?",
                                 "SELECT score FROM scores WHERE team=?"};
        for (int key = 0; key < 2; key++) {
            check(sqlite3_prepare_v2(db, queries[key], -1, &p, NULL));
            int id = 0;
            double start = 0;
            for (int i = -count; i < count; i++) {
                if (!i) start = now_ns();
                id = (id + 8190) % count + 1;
                if (key) check(sqlite3_bind_text(p, 1, labels[id], 4, SQLITE_STATIC));
                else check(sqlite3_bind_int64(p, 1, id));
                if (sqlite3_step(p) != SQLITE_ROW || sqlite3_column_int64(p, 0) != id % 997) abort();
                check(sqlite3_reset(p));
            }
            printf("%s %.2f ns/read\n", key ? "team" : "id", (now_ns() - start) / count);
            check(sqlite3_finalize(p));
        }
    } else {
        check(sqlite3_exec(db, "PRAGMA journal_mode=WAL;PRAGMA synchronous=FULL;PRAGMA fullfsync=ON;PRAGMA checkpoint_fullfsync=ON;"
                              "CREATE TABLE scores(id INTEGER PRIMARY KEY,score INTEGER NOT NULL,"
                              "team TEXT NOT NULL)", NULL, NULL, NULL));
        int grouped = !strcmp(stage, "grouped");
        if (grouped || !strcmp(stage, "indexed"))
            check(sqlite3_exec(db, "CREATE INDEX scores_by_team ON scores(team)", NULL, NULL, NULL));
        else if (strcmp(stage, "base")) abort();
        const char *extra = getenv("DENSE_EXTRA_FULLSYNC");
        if (extra && !strcmp(extra, "1")) {
#ifdef __APPLE__
            char *wal = sqlite3_mprintf("%s-wal", sqlite3_db_filename(db, "main"));
            if (!wal) abort();
            wal_fd = open(wal, O_RDWR);
            sqlite3_free(wal);
            if (wal_fd < 0) { perror("open WAL"); exit(1); }
#else
            fprintf(stderr, "DENSE_EXTRA_FULLSYNC requires macOS\n");
            exit(1);
#endif
        }
        int rows = grouped ? 16 : batch;
        char insert[64 + batch * 8] = "INSERT INTO scores(id,score,team) VALUES (?,?,?)";
        for (int i = 1; i < rows; i++) strcat(insert, ",(?,?,?)");
        check(sqlite3_prepare_v2(db, insert, -1, &p, NULL));
        double start = now_ns();
        for (int i = 1; i <= count; i += rows) {
            if (grouped && (i - 1) % batch == 0) check(sqlite3_exec(db, "BEGIN", NULL, NULL, NULL));
            for (int k = 0; k < rows; k++) {
                int id = i + k;
                check(sqlite3_bind_int64(p, k * 3 + 1, id));
                check(sqlite3_bind_int64(p, k * 3 + 2, id % 997));
                check(sqlite3_bind_text(p, k * 3 + 3, labels[id], 4, SQLITE_STATIC));
            }
            if (sqlite3_step(p) != SQLITE_DONE || sqlite3_changes(db) != rows) abort();
            if (grouped && (i + rows - 1) % batch == 0) check(sqlite3_exec(db, "COMMIT", NULL, NULL, NULL));
#ifdef __APPLE__
            if (wal_fd >= 0 && (i + rows - 1) % batch == 0 && fcntl(wal_fd, F_FULLFSYNC, 0) < 0) {
                perror("F_FULLFSYNC");
                exit(1);
            }
#endif
            check(sqlite3_reset(p));
        }
        printf("%s %.4f s\n", wal_fd >= 0 ? "load+fullsync" : "load", (now_ns() - start) / 1e9);
        check(sqlite3_finalize(p));
    }
    check(sqlite3_close(db));
    if (wal_fd >= 0 && close(wal_fd)) abort();
}

int main(int argc, char **argv) {
    if (argc == 3) {
        dense(argv[1], argv[2]);
        return 0;
    }
    if (argc != 1) return 1;
    printf("SQLite %s\n", sqlite3_libversion());
    for (int file = 0; file < 2; file++)
        for (int indexed = 0; indexed < 2; indexed++)
            for (int i = 0; i < 3; i++) run(file, indexed);
    return 0;
}
