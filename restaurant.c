/*
 * restaurant.c
 * MÔ PHỎNG NHÀ HÀNG THỦY TẠ (HỒ GƯƠM) - NHIỀU ĐẦU BẾP - ĐA LUỒNG
 * Ngôn ngữ: C (POSIX threads - pthread)
 *
 * Biên dịch:  gcc -O2 -Wall -Wextra -pthread -o restaurant restaurant.c
 * Chạy:       ./restaurant                       (nhập số đầu bếp, số món từ bàn phím)
 *             ./restaurant <đầu_bếp> <món> [seed] (truyền tham số, seed tuỳ chọn)
 *
 * Cơ chế chính:
 *  - Mỗi đầu bếp = 1 luồng (pthread_create).
 *  - Hàng đợi FIFO dùng chung (TaskQueue) được bảo vệ bằng mutex; lấy món
 *    (pop) là một thao tác nguyên tử => mỗi món chỉ được 1 đầu bếp lấy, 1 lần.
 *  - stats_lock bảo vệ dữ liệu thống kê dùng chung; KHÔNG giữ khoá khi sleep.
 *  - log_lock giữ cho các dòng in ra màn hình / ghi file không bị xen lẫn.
 *  - Luồng tự kết thúc khi hàng đợi rỗng; main dùng pthread_join chờ tất cả.
 */
#define _POSIX_C_SOURCE 200809L
#include <ctype.h>
#include <errno.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#define MAX_DISHES 20
#define MAX_CHEFS  50
#define MIN_TIME   1      /* giây */
#define MAX_TIME   5      /* giây */
#define LOG_FILE   "restaurant_log.txt"

/* ------------------------------ Kiểu dữ liệu ------------------------------ */
typedef struct {
    int    id;                 /* số thứ tự món (1..N)            */
    char   code[16];           /* mã món: M01, M02, ...           */
    const char *name;          /* tên món                         */
    int    cook_time;          /* thời gian chế biến dự kiến (s)  */
    int    chef_id;            /* đầu bếp thực hiện               */
    struct timespec start_ts;  /* thời điểm bắt đầu (đồng hồ thật) */
    struct timespec end_ts;    /* thời điểm kết thúc              */
    double actual;             /* thời gian thực tế (s)           */
    int    processed;          /* số lần được chế biến (phải = 1) */
} Dish;

typedef struct {               /* Hàng đợi FIFO an toàn đa luồng  */
    Dish *items[MAX_DISHES];
    int head, tail;
    pthread_mutex_t lock;
} TaskQueue;

typedef struct {
    int       id;
    pthread_t tid;
    int       count;               /* số món đã nấu              */
    double    total_time;          /* tổng thời gian nấu thực tế */
    Dish     *done[MAX_DISHES];    /* các món đã hoàn thành      */
} Chef;

/* ------------------------------ Biến toàn cục ------------------------------ */
static Dish  dishes[MAX_DISHES];
static Chef  chefs[MAX_CHEFS];
static int   num_dishes = 0, num_chefs = 0;
static int   total_done = 0;                      /* dữ liệu thống kê chung */
static TaskQueue queue;
static pthread_mutex_t stats_lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_mutex_t log_lock   = PTHREAD_MUTEX_INITIALIZER;
static FILE *logf = NULL;

static const char *MENU[MAX_DISHES] = {
    "Phở bò", "Bún chả", "Chả cá Lã Vọng", "Bún thang", "Bánh cuốn",
    "Nem rán", "Gà nướng", "Cá kho tộ", "Canh chua cá", "Thịt kho tàu",
    "Rau muống xào tỏi", "Đậu phụ sốt cà chua", "Bò lúc lắc", "Tôm rang me",
    "Cơm rang dưa bò", "Gỏi cuốn", "Bánh xèo", "Mực xào sả ớt",
    "Chè hạt sen", "Xôi xéo"
};

/* ------------------------------ Tiện ích ------------------------------ */
static void write_out(const char *s)
{
    pthread_mutex_lock(&log_lock);
    fputs(s, stdout);
    fflush(stdout);
    if (logf) { fputs(s, logf); fflush(logf); }
    pthread_mutex_unlock(&log_lock);
}

static void emit(const char *fmt, ...)
{
    char buf[4096];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(buf, sizeof buf, fmt, ap);
    va_end(ap);
    write_out(buf);
}

static void fmt_ts(const struct timespec *ts, char *buf, size_t n)
{
    struct tm tm;
    localtime_r(&ts->tv_sec, &tm);
    size_t l = strftime(buf, n, "%H:%M:%S", &tm);
    snprintf(buf + l, n - l, ".%03ld", ts->tv_nsec / 1000000L);
}

/* In một dòng có gắn mốc thời gian [HH:MM:SS.mmm] */
static void log_ts(const char *fmt, ...)
{
    char body[2048], line[2300], t[32];
    struct timespec now;
    va_list ap;
    clock_gettime(CLOCK_REALTIME, &now);
    fmt_ts(&now, t, sizeof t);
    va_start(ap, fmt);
    vsnprintf(body, sizeof body, fmt, ap);
    va_end(ap);
    snprintf(line, sizeof line, "[%s] %s\n", t, body);
    write_out(line);
}

static double diff_sec(const struct timespec *a, const struct timespec *b)
{
    return (double)(b->tv_sec - a->tv_sec) + (double)(b->tv_nsec - a->tv_nsec) / 1e9;
}

static void sleep_seconds(int sec)
{
    struct timespec req = { sec, 0 }, rem;
    while (nanosleep(&req, &rem) == -1 && errno == EINTR) req = rem;
}

/* Đếm số ký tự UTF-8 để căn cột đúng với chữ có dấu */
static int utf8_len(const char *s)
{
    int n = 0;
    for (; *s; s++) if (((unsigned char)*s & 0xC0) != 0x80) n++;
    return n;
}
static int padn(const char *s, int w) { int n = w - utf8_len(s); return n > 0 ? n : 0; }

/* ------------------------------ Hàng đợi FIFO ------------------------------ */
static void queue_init(TaskQueue *q)
{
    q->head = q->tail = 0;
    pthread_mutex_init(&q->lock, NULL);
}

static void queue_push(TaskQueue *q, Dish *d)
{
    pthread_mutex_lock(&q->lock);
    q->items[q->tail++] = d;
    pthread_mutex_unlock(&q->lock);
}

/* Tương đương queue.get_nowait(): trả NULL nếu hàng đợi rỗng */
static Dish *queue_pop(TaskQueue *q)
{
    Dish *d = NULL;
    pthread_mutex_lock(&q->lock);
    if (q->head < q->tail) d = q->items[q->head++];
    pthread_mutex_unlock(&q->lock);
    return d;
}

/* ------------------------------ Luồng đầu bếp ------------------------------ */
static void *chef_work(void *arg)
{
    Chef *c = (Chef *)arg;
    Dish *d;

    while ((d = queue_pop(&queue)) != NULL) {   /* mỗi món chỉ được 1 luồng lấy */
        struct timespec m0, m1;
        d->chef_id = c->id;                     /* d đang thuộc riêng luồng này */

        clock_gettime(CLOCK_REALTIME, &d->start_ts);
        clock_gettime(CLOCK_MONOTONIC, &m0);
        log_ts("Đầu bếp %d đang nấu món %s trong %d giây...", c->id, d->name, d->cook_time);

        sleep_seconds(d->cook_time);            /* KHÔNG giữ khoá khi sleep */

        clock_gettime(CLOCK_MONOTONIC, &m1);
        clock_gettime(CLOCK_REALTIME, &d->end_ts);
        d->actual = diff_sec(&m0, &m1);
        log_ts("Đầu bếp %d đã hoàn thành món %s!", c->id, d->name);

        pthread_mutex_lock(&stats_lock);        /* chỉ khoá khi cập nhật thống kê */
        c->done[c->count++] = d;
        c->total_time += d->actual;
        d->processed++;
        total_done++;
        pthread_mutex_unlock(&stats_lock);
    }
    log_ts("Đầu bếp %d: hàng đợi đã hết món, kết thúc ca làm việc.", c->id);
    return NULL;
}

/* ------------------------------ Nhập liệu ------------------------------ */
/* 0: hợp lệ, 1: không phải số nguyên, 2: ngoài phạm vi */
static int parse_int(const char *s, int lo, int hi, int *out)
{
    char *end;
    errno = 0;
    long v = strtol(s, &end, 10);
    if (end == s || errno == ERANGE) return 1;
    while (isspace((unsigned char)*end)) end++;
    if (*end != '\0') return 1;
    if (v < lo || v > hi) return 2;
    *out = (int)v;
    return 0;
}

/* allow_blank: Enter để trống => trả 0 (dùng giá trị mặc định) */
static int ask_int(const char *prompt, int lo, int hi, int allow_blank)
{
    char line[128];
    for (;;) {
        printf("%s", prompt);
        fflush(stdout);
        if (!fgets(line, sizeof line, stdin)) {
            fprintf(stderr, "\nKhông đọc được dữ liệu nhập. Thoát chương trình.\n");
            exit(1);
        }
        line[strcspn(line, "\r\n")] = '\0';
        char *p = line;
        while (isspace((unsigned char)*p)) p++;
        if (*p == '\0') {
            if (allow_blank) return 0;
            printf("  ! Không được để trống. Vui lòng nhập số nguyên từ %d đến %d.\n", lo, hi);
            continue;
        }
        int v, r = parse_int(p, lo, hi, &v);
        if (r == 0) return v;
        if (r == 1) printf("  ! Dữ liệu không hợp lệ: \"%s\" không phải số nguyên.\n", p);
        else        printf("  ! Giá trị phải nằm trong khoảng %d đến %d.\n", lo, hi);
    }
}

static void usage(const char *prog)
{
    fprintf(stderr, "Cách dùng: %s [<số_đầu_bếp 1-%d> <số_món 1-%d> [seed]]\n",
            prog, MAX_CHEFS, MAX_DISHES);
}

/* ------------------------------ Hiển thị ------------------------------ */
static void print_menu(void)
{
    emit("\n===== DANH SÁCH MÓN ĂN (%d món, theo thứ tự hàng đợi FIFO) =====\n", num_dishes);
    emit("%s%*s| %s%*s| %s\n", "Mã", padn("Mã", 5), "", "Tên món", padn("Tên món", 24), "",
         "Thời gian chế biến (s)");
    emit("-----+-------------------------+-----------------------\n");
    for (int i = 0; i < num_dishes; i++) {
        Dish *d = &dishes[i];
        emit("%-5s| %s%*s| %d\n", d->code, d->name, padn(d->name, 24), "", d->cook_time);
    }
    emit("\n");
}

static void print_log_table(void)
{
    emit("\n===== NHẬT KÝ CHẾ BIẾN TỪNG MÓN =====\n");
    emit("%s%*s| %s%*s| %s%*s| %s%*s| %s%*s| %s\n",
         "Mã", padn("Mã", 5), "", "Tên món", padn("Tên món", 22), "",
         "Đầu bếp", padn("Đầu bếp", 10), "", "Bắt đầu", padn("Bắt đầu", 13), "",
         "Kết thúc", padn("Kết thúc", 13), "", "Thực tế (s)");
    emit("-----+-----------------------+-----------+--------------+--------------+------------\n");
    for (int i = 0; i < num_dishes; i++) {
        Dish *d = &dishes[i];
        char s[32], e[32];
        fmt_ts(&d->start_ts, s, sizeof s);
        fmt_ts(&d->end_ts, e, sizeof e);
        emit("%-5s| %s%*s| Đầu bếp %-2d| %-13s| %-13s| %.3f\n", d->code, d->name,
             padn(d->name, 22), "", d->chef_id, s, e, d->actual);
    }
}

static void print_stats(double wall)
{
    double seq = 0;
    for (int i = 0; i < num_dishes; i++) seq += dishes[i].actual;

    emit("\n===== BẢNG THỐNG KÊ THEO ĐẦU BẾP =====\n");
    emit("%s%*s| %s%*s| %s\n", "Đầu bếp", padn("Đầu bếp", 12), "", "Số món", padn("Số món", 12), "",
         "Tổng thời gian chế biến (s)");
    emit("------------+-------------+----------------------------\n");
    pthread_mutex_lock(&stats_lock);
    for (int i = 0; i < num_chefs; i++) {
        Chef *c = &chefs[i];
        char nm[32];
        snprintf(nm, sizeof nm, "Đầu bếp %d", c->id);
        emit("%s%*s| %-12d| %.3f\n", nm, padn(nm, 12), "", c->count, c->total_time);
    }
    emit("\n----- Danh sách món đã hoàn thành của từng đầu bếp -----\n");
    for (int i = 0; i < num_chefs; i++) {
        Chef *c = &chefs[i];
        char list[2048] = "";
        for (int k = 0; k < c->count; k++) {
            if (k) strncat(list, ", ", sizeof list - strlen(list) - 1);
            strncat(list, c->done[k]->name, sizeof list - strlen(list) - 1);
        }
        emit("Đầu bếp %d (%d món): %s\n", c->id, c->count, c->count ? list : "(không có món nào)");
    }
    pthread_mutex_unlock(&stats_lock);

    emit("\n----- Đánh giá hiệu quả song song -----\n");
    emit("Tổng thời gian nếu nấu tuần tự (1 đầu bếp): %.2f giây\n", seq);
    emit("Thời gian thực tế của chương trình        : %.2f giây\n", wall);
    emit("Tăng tốc (speedup)                        : %.2fx\n", wall > 0 ? seq / wall : 0.0);
}

/* Kiểm tra: không sót, không trùng */
static int verify(void)
{
    int ok = 1, sum = 0;
    pthread_mutex_lock(&stats_lock);
    for (int i = 0; i < num_dishes; i++)
        if (dishes[i].processed != 1) {
            ok = 0;
            emit("  ! LỖI: món %s được chế biến %d lần\n", dishes[i].code, dishes[i].processed);
        }
    for (int i = 0; i < num_chefs; i++) sum += chefs[i].count;
    if (sum != num_dishes || total_done != num_dishes) ok = 0;
    pthread_mutex_unlock(&stats_lock);
    emit("\n----- Kiểm tra tính đúng đắn -----\n");
    emit("Số món: %d | Tổng món các đầu bếp đã nấu: %d | Bộ đếm chung: %d\n",
         num_dishes, sum, total_done);
    emit("Kết quả: %s\n", ok ? "ĐÚNG - mỗi món được chế biến đúng 1 lần, không sót, không trùng."
                              : "SAI - có món bị sót hoặc trùng!");
    return ok;
}

/* ------------------------------ main ------------------------------ */
int main(int argc, char **argv)
{
    unsigned seed = (unsigned)time(NULL) ^ (unsigned)getpid();

    printf("=== NHÀ HÀNG THỦY TẠ (HỒ GƯƠM) - MÔ PHỎNG NHIỀU ĐẦU BẾP - ĐA LUỒNG ===\n");

    if (argc == 1) {
        char p1[128], p2[128];
        snprintf(p1, sizeof p1, "Nhập số lượng đầu bếp (1-%d, Enter = 3): ", MAX_CHEFS);
        snprintf(p2, sizeof p2, "Nhập số lượng món ăn  (1-%d, Enter = ngẫu nhiên 10-20): ", MAX_DISHES);
        num_chefs  = ask_int(p1, 1, MAX_CHEFS, 1);
        num_dishes = ask_int(p2, 1, MAX_DISHES, 1);
    } else if (argc == 3 || argc == 4) {
        int sd;
        if (parse_int(argv[1], 1, MAX_CHEFS, &num_chefs) != 0 ||
            parse_int(argv[2], 1, MAX_DISHES, &num_dishes) != 0) {
            fprintf(stderr, "Tham số không hợp lệ.\n");
            usage(argv[0]);
            return 1;
        }
        if (argc == 4) {
            if (parse_int(argv[3], 0, 2147483647, &sd) != 0) {
                fprintf(stderr, "Seed không hợp lệ.\n");
                usage(argv[0]);
                return 1;
            }
            seed = (unsigned)sd;
        }
    } else {
        usage(argv[0]);
        return 1;
    }

    srand(seed);
    if (num_chefs == 0)  num_chefs = 3;
    if (num_dishes == 0) num_dishes = 10 + rand() % 11;   /* 10..20 */

    logf = fopen(LOG_FILE, "w");
    if (!logf) fprintf(stderr, "Cảnh báo: không mở được %s, chỉ ghi log ra màn hình.\n", LOG_FILE);

    emit("\nSố đầu bếp: %d | Số món ăn: %d\n", num_chefs, num_dishes);
    if (num_chefs > num_dishes)
        emit("(Lưu ý: số đầu bếp lớn hơn số món => một số đầu bếp sẽ không có món để nấu)\n");

    /* A. Khởi tạo danh sách món ăn (tên xáo trộn ngẫu nhiên, Fisher-Yates) */
    int idx[MAX_DISHES];
    for (int i = 0; i < MAX_DISHES; i++) idx[i] = i;
    for (int i = MAX_DISHES - 1; i > 0; i--) {
        int j = rand() % (i + 1), t = idx[i]; idx[i] = idx[j]; idx[j] = t;
    }
    queue_init(&queue);
    for (int i = 0; i < num_dishes; i++) {
        Dish *d = &dishes[i];
        d->id = i + 1;
        snprintf(d->code, sizeof d->code, "M%02d", d->id);
        d->name = MENU[idx[i]];
        d->cook_time = MIN_TIME + rand() % (MAX_TIME - MIN_TIME + 1);   /* 1..5 giây */
        queue_push(&queue, d);                                          /* FIFO */
    }
    print_menu();

    /* B. Khởi tạo và chạy các luồng đầu bếp đồng thời */
    emit("===== BẮT ĐẦU CHẾ BIẾN =====\n");
    struct timespec w0, w1;
    clock_gettime(CLOCK_MONOTONIC, &w0);
    for (int i = 0; i < num_chefs; i++) {
        chefs[i].id = i + 1;
        if (pthread_create(&chefs[i].tid, NULL, chef_work, &chefs[i]) != 0) {
            fprintf(stderr, "Không tạo được luồng cho đầu bếp %d\n", i + 1);
            num_chefs = i;           /* chỉ join các luồng đã tạo */
            break;
        }
    }
    if (num_chefs == 0) { fprintf(stderr, "Không có luồng nào chạy.\n"); return 1; }

    /* C. Chờ tất cả đầu bếp hoàn thành */
    for (int i = 0; i < num_chefs; i++) pthread_join(chefs[i].tid, NULL);
    clock_gettime(CLOCK_MONOTONIC, &w1);

    emit("\nTất cả các món ăn đã được chế biến xong!\n");

    print_log_table();
    print_stats(diff_sec(&w0, &w1));
    int ok = verify();

    if (logf) {
        printf("\nNhật ký đã được lưu vào tệp %s\n", LOG_FILE);
        fclose(logf);
        logf = NULL;
    }
    return ok ? 0 : 2;
}
