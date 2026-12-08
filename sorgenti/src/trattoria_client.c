#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>
#include <sys/types.h>
#include <sys/stat.h>
#include <sys/ipc.h>
#include <sys/msg.h>
#include <sys/sem.h>
#include <sys/shm.h>
#include <pthread.h>

#include "ipc.h"

#define NOBODY (-1)
#define POLL_PERIOD_NS 1000000L
#define RECOVERY_UNITS 20.0
#define NUM_STUDENTS 2
#define NUM_EXPECTED_STAFF 3
#define MAX_NOTES (NUM_ROLES * 4)
#define NUM_BUCKETS 3

typedef struct {
    int c2s_qid;
    int s2c_qid;
    int fatigue_qid;
    int sem_id;
    const shm_diningroom_t *dining;
    const shm_kitchen_t *kitchen;
    const shm_cashdesk_t *cashdesk;
    shm_blackboard_t *blackboard;
} ipc_t;

typedef union {
    long mtype;
    msg_welcome_t welcome;
    msg_instance_t instance;
    msg_instance_done_t done;
    msg_end_t end;
    msg_error_t error;
} server_msg_t;

typedef struct {
    int instance_over;
    strategy_t strategy;
    int speed;
    int plan[NUM_ROLES];
    level_t fatigue[MAX_STAFF][NUM_ROLES];
    double left_at[MAX_STAFF][NUM_ROLES];
} shared_state_t;

static const char *student_ids[NUM_STUDENTS] = { "MA", "MB" };

static strategy_t opt_strategy = STRATEGY_NONE;
static int opt_verbose = 0;

static ipc_t ipc;
static msg_welcome_t welcome;

static shared_state_t state;
static pthread_mutex_t state_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t state_cond = PTHREAD_COND_INITIALIZER;

static pthread_t staff_threads[MAX_STAFF];
static int staff_ids[MAX_STAFF];

static const char *expected_names[NUM_EXPECTED_STAFF] = { "Omar", "Matteo", "Paolo" };
static const int profit_plan[NUM_ROLES] = {
    [ROLE_WAITER] = 0, [ROLE_COOK] = 0, [ROLE_HELPER] = 2, [ROLE_CASHIER] = 1, [ROLE_DISHWASHER] = 2
};
static const int reputation_plan[NUM_ROLES] = {
    [ROLE_WAITER] = 1, [ROLE_COOK] = 1, [ROLE_HELPER] = 0, [ROLE_CASHIER] = 2, [ROLE_DISHWASHER] = 0
};

// ---- Error handling ----

static void errExit(const char *msg)
{
    perror(msg);
    exit(EXIT_FAILURE);
}

static void pthread_check(int rc, const char *what)
{
    if (rc != 0) {
        fprintf(stderr, "%s: %s\n", what, strerror(rc));
        exit(EXIT_FAILURE);
    }
}

static void lock_state(void)
{
    pthread_check(pthread_mutex_lock(&state_mutex), "pthread_mutex_lock");
}

static void unlock_state(void)
{
    pthread_check(pthread_mutex_unlock(&state_mutex), "pthread_mutex_unlock");
}

// ---- Time ----

static struct timespec now_timespec(void)
{
    struct timespec ts;
    if (clock_gettime(CLOCK_REALTIME, &ts) == -1) errExit("clock_gettime failed");
    return ts;
}

static double now_seconds(void)
{
    struct timespec ts = now_timespec();
    return ts.tv_sec + ts.tv_nsec / 1e9;
}

static struct timespec poll_deadline(void)
{
    struct timespec ts = now_timespec();

    ts.tv_nsec += POLL_PERIOD_NS;
    if (ts.tv_nsec >= 1000000000L) {
        ts.tv_sec++;
        ts.tv_nsec -= 1000000000L;
    }
    return ts;
}

// ---- Names ----

static const char *strategy_name(strategy_t s)
{
    switch (s) {
        case STRATEGY_PROFIT: return "profit";
        case STRATEGY_REPUTATION: return "reputation";
        default: return "(none)";
    }
}

static const char *role_name(role_t r)
{
    switch (r) {
        case ROLE_WAITER: return "waiter";
        case ROLE_COOK: return "cook";
        case ROLE_HELPER: return "helper";
        case ROLE_CASHIER: return "cashier";
        case ROLE_DISHWASHER: return "dishwasher";
        case ROLE_NONE: return "none";
    }
    return "?";
}

static const char *level_name(level_t l)
{
    switch (l) {
        case LVL_NONE: return "none";
        case LVL_LOW: return "a little";
        case LVL_MED: return "quite";
        case LVL_HIGH: return "very";
    }
    return "?";
}

static const char *bucket_name(param_bucket_t b)
{
    switch (b) {
        case PARAM_LOW: return "low";
        case PARAM_MEDIUM: return "medium";
        case PARAM_HIGH: return "high";
    }
    return "?";
}

static const char *member_name(int id)
{
    if (id < 0 || id >= welcome.staff_n) return "-";
    return welcome.staff[id].name;
}

// ---- Command line ----

static void usage(const char *prog)
{
    fprintf(stderr, "Usage: %s [--strategy profit|reputation] [--verbose]\n", prog);
    exit(1);
}

static void parse_args(int argc, char *argv[])
{
    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--verbose") == 0) opt_verbose = 1;
        else if (strcmp(argv[i], "--strategy") == 0 && i + 1 < argc) {
            i++;
            if (strcmp(argv[i], "profit") == 0) opt_strategy = STRATEGY_PROFIT;
            else if (strcmp(argv[i], "reputation") == 0) opt_strategy = STRATEGY_REPUTATION;
            else usage(argv[0]);
        } else usage(argv[0]);
    }
}

// ---- System V IPC ----

static key_t ipc_key(int proj)
{
    key_t key = ftok(TRATTORIA_FTOK_PATH, proj);
    if (key == -1) errExit("ftok failed");
    return key;
}

static int open_queue(int proj)
{
    int qid = msgget(ipc_key(proj), S_IRUSR | S_IWUSR);
    if (qid == -1) errExit("msgget failed");
    return qid;
}

static void *attach_memory(int proj, size_t size, int shmflg)
{
    int shmid = shmget(ipc_key(proj), size, S_IRUSR | S_IWUSR);
    if (shmid == -1) errExit("shmget failed");

    void *addr = shmat(shmid, NULL, shmflg);
    if (addr == (void *)-1) errExit("shmat failed");
    return addr;
}

static void ipc_open(void)
{
    ipc.c2s_qid = open_queue(PROJ_MSG_C2S);
    ipc.s2c_qid = open_queue(PROJ_MSG_S2C);
    ipc.fatigue_qid = open_queue(PROJ_MSG_FATIGUE);

    ipc.sem_id = semget(ipc_key(PROJ_SEM), SEM_NSEMS, S_IRUSR | S_IWUSR);
    if (ipc.sem_id == -1) errExit("semget failed");

    ipc.dining = attach_memory(PROJ_DININGROOM, sizeof(shm_diningroom_t), SHM_RDONLY);
    ipc.kitchen = attach_memory(PROJ_KITCHEN, sizeof(shm_kitchen_t), SHM_RDONLY);
    ipc.cashdesk = attach_memory(PROJ_CASHDESK, sizeof(shm_cashdesk_t), SHM_RDONLY);
    ipc.blackboard = attach_memory(PROJ_BLACKBOARD, sizeof(shm_blackboard_t), 0);
}

static void ipc_close(void)
{
    if (shmdt(ipc.dining) == -1 || shmdt(ipc.kitchen) == -1 ||
        shmdt(ipc.cashdesk) == -1 || shmdt(ipc.blackboard) == -1) errExit("shmdt failed");
}

static void blackboard_sem(int op)
{
    struct sembuf sop;
    sop.sem_num = SEMIDX_BLACKBOARD;
    sop.sem_op = op;
    sop.sem_flg = 0;

    while (semop(ipc.sem_id, &sop, 1) == -1) {
        if (errno != EINTR) errExit("semop failed");
    }
}

// ---- Protocol ----

static void send_hello(void)
{
    msg_hello_t hello;
    memset(&hello, 0, sizeof(hello));
    hello.mtype = MSGTYPE_HELLO;
    hello.pid = getpid();

    hello.studentid_n = NUM_STUDENTS;
    for (int i = 0; i < NUM_STUDENTS; i++)
        strcpy(hello.studentids[i], student_ids[i]);

    hello.has_strategy = TR_FALSE;
    if (opt_strategy != STRATEGY_NONE) hello.has_strategy = TR_TRUE;
    hello.strategy = opt_strategy;

    while (msgsnd(ipc.c2s_qid, &hello, sizeof(hello) - sizeof(long), 0) == -1) {
        if (errno != EINTR) errExit("msgsnd failed");
    }
}

static void receive_server_message(server_msg_t *msg)
{
    while (msgrcv(ipc.s2c_qid, msg, sizeof(server_msg_t) - sizeof(long), 0, 0) == -1) {
        if (errno != EINTR) errExit("msgrcv failed");
    }
}

static void print_welcome(void)
{
    printf("[client] connected: staff=%d tables=%d verify=%d strategy=%s\n", welcome.staff_n,
        welcome.tables_n, welcome.verify_mode, strategy_name(opt_strategy));

    for (int i = 0; i < welcome.staff_n; i++) {
        const staff_member_t *s = &welcome.staff[i];
        printf("staff[%d]=%s\n", i, s->name);
        printf("skills: waiter=%s  cook=%s  helper=%s  cashier=%s\n",
            bucket_name(s->skills[SKILL_WAITER]), bucket_name(s->skills[SKILL_COOK]),
            bucket_name(s->skills[SKILL_HELPER]), bucket_name(s->skills[SKILL_CASHIER]));
        printf("traits: patience=%s  sociability=%s  professionalism=%s  resilience=%s\n",
            bucket_name(s->traits[TRAIT_PATIENCE]), bucket_name(s->traits[TRAIT_SOCIABILITY]),
            bucket_name(s->traits[TRAIT_PROFESSIONALITY]), bucket_name(s->traits[TRAIT_RESISTANCE]));
    }

    if (welcome.staff_n != NUM_EXPECTED_STAFF) {
        printf("[client] warning: expected %d staff members, received %d\n", NUM_EXPECTED_STAFF,
            welcome.staff_n);
        return;
    }

    for (int i = 0; i < NUM_EXPECTED_STAFF; i++) {
        if (strcmp(welcome.staff[i].name, expected_names[i]) == 0) continue;
        printf("[client] warning: staff[%d] is %s, the plans expect %s\n", i, welcome.staff[i].name,
            expected_names[i]);
    }
}

static int receive_welcome(void)
{
    server_msg_t msg;
    receive_server_message(&msg);

    if (msg.mtype == MSGTYPE_ERROR) {
        printf("[client] received ERROR %d: %s\n", msg.error.code, msg.error.message);
        return 0;
    }
    if (msg.mtype != MSGTYPE_WELCOME) {
        fprintf(stderr, "[client] expected WELCOME, received message type %ld\n", msg.mtype);
        return 0;
    }

    welcome = msg.welcome;
    print_welcome();
    return 1;
}

// ---- Blackboard ----

static void print_plan(const int plan[NUM_ROLES])
{
    struct timespec ts = now_timespec();
    printf("[client] %ld.%03ld plan: waiter=%s cook=%s helper=%s cashier=%s dishwasher=%s\n",
        (long)ts.tv_sec, ts.tv_nsec / 1000000, member_name(plan[ROLE_WAITER]),
        member_name(plan[ROLE_COOK]), member_name(plan[ROLE_HELPER]),
        member_name(plan[ROLE_CASHIER]), member_name(plan[ROLE_DISHWASHER]));
}

static void publish_plan(void)
{
    int copy[NUM_ROLES];

    blackboard_sem(-1);
    lock_state();
    for (int t = 0; t < welcome.tables_n; t++) {
        ipc.blackboard->tables[t].waiter = state.plan[ROLE_WAITER];
        ipc.blackboard->tables[t].cleaner = state.plan[ROLE_HELPER];
    }
    ipc.blackboard->cook = state.plan[ROLE_COOK];
    ipc.blackboard->cashier = state.plan[ROLE_CASHIER];
    ipc.blackboard->dishwasher = state.plan[ROLE_DISHWASHER];
    memcpy(copy, state.plan, sizeof(copy));
    unlock_state();
    blackboard_sem(+1);

    if (opt_verbose) print_plan(copy);
}

// ---- Fatigue ----

static int receive_fatigue(long type, msg_fatigue_t *msg)
{
    while (msgrcv(ipc.fatigue_qid, msg, sizeof(*msg) - sizeof(long), type, IPC_NOWAIT) == -1) {
        if (errno == ENOMSG) return 0;
        if (errno != EINTR) errExit("msgrcv failed");
    }
    return 1;
}

static int read_notifications(int m, msg_fatigue_t notes[])
{
    int n = 0;
    while (n < MAX_NOTES && receive_fatigue(m + 1, &notes[n]))
        n++;

    if (!opt_verbose) return n;

    for (int i = 0; i < n; i++)
        printf("[client] %s is %s tired as a %s\n", member_name(m), level_name(notes[i].new_lvl),
            role_name(notes[i].role));
    return n;
}

static void record_fatigue(int m, const msg_fatigue_t *msg, double now)
{
    if (msg->role < 0 || msg->role >= NUM_ROLES) return;

    state.fatigue[m][msg->role] = msg->new_lvl;
    if (state.left_at[m][msg->role] >= 0) state.left_at[m][msg->role] = now;
}

static level_t estimated_fatigue(int n, role_t r, double now)
{
    level_t level = state.fatigue[n][r];
    if (state.left_at[n][r] < 0) return level;

    int drops = (int)((now - state.left_at[n][r]) * state.speed / RECOVERY_UNITS);
    return drops >= (int)level ? LVL_NONE : (level_t)(level - drops);
}

// ---- Rotation ----

static skill_t role_skill(role_t r)
{
    switch (r) {
    case ROLE_WAITER: return SKILL_WAITER;
    case ROLE_COOK: return SKILL_COOK;
    case ROLE_CASHIER: return SKILL_CASHIER;
    default: return SKILL_HELPER;
    }
}

static int role_score(int n, role_t r)
{
    const staff_member_t *s = &welcome.staff[n];
    int skill = s->skills[role_skill(r)];

    if (state.strategy != STRATEGY_REPUTATION) return skill;
    if (r == ROLE_COOK || r == ROLE_WAITER) return s->traits[TRAIT_PROFESSIONALITY] * NUM_BUCKETS + skill;
    if (r == ROLE_CASHIER) return s->traits[TRAIT_SOCIABILITY] * NUM_BUCKETS + skill;
    return skill;
}

static void hand_over_role(int from, int to, role_t r, double now)
{
    state.left_at[from][r] = now;
    state.fatigue[to][r] = estimated_fatigue(to, r, now);
    state.left_at[to][r] = -1;
    state.plan[r] = to;
}

static int covers_any_role(int m)
{
    for (int r = 0; r < NUM_ROLES; r++) {
        if (state.plan[r] == m) return 1;
    }
    return 0;
}

static int choose_substitute(int m, role_t r, double now)
{
    int best = NOBODY;

    for (int n = 0; n < welcome.staff_n; n++) {
        if (n == m || estimated_fatigue(n, r, now) >= LVL_MED) continue;

        if (best == NOBODY) best = n;
        else if (role_score(n, r) > role_score(best, r)) best = n;
        else if (role_score(n, r) == role_score(best, r) &&
            estimated_fatigue(n, r, now) < estimated_fatigue(best, r, now)) best = n;
    }
    return best;
}

static int rotate_role(int m, role_t r, double now)
{
    int n = choose_substitute(m, r, now);
    if (n == NOBODY) return 0;

    hand_over_role(m, n, r, now);
    if (covers_any_role(m)) return 1;

    int best = ROLE_NONE;
    for (int q = 0; q < NUM_ROLES; q++) {
        if (q == r || state.plan[q] != n) continue;
        if (best == ROLE_NONE || estimated_fatigue(m, q, now) < estimated_fatigue(m, best, now)) best = q;
    }

    if (best != ROLE_NONE) hand_over_role(n, m, best, now);
    return 1;
}

static int check_rotation(int m, double now)
{
    int changed = 0;

    for (int r = 0; r < NUM_ROLES; r++) {
        if (state.plan[r] != m || state.fatigue[m][r] < LVL_MED) continue;
        if (rotate_role(m, r, now)) changed = 1;
    }
    return changed;
}

// ---- Staff threads ----

static int wait_next_check(int m)
{
    struct timespec deadline = poll_deadline();
    int rc = pthread_cond_timedwait(&state_cond, &state_mutex, &deadline);
    if (rc == 0 || rc == ETIMEDOUT) return 1;

    if (rc == EPERM || rc == EINVAL) fprintf(stderr, "pthread_cond_timedwait (%s): %s\n", member_name(m), strerror(rc));
    else fprintf(stderr, "pthread_cond_timedwait (%s): unexpected error %d\n", member_name(m), rc);

    rc = pthread_mutex_unlock(&state_mutex);
    if (rc != 0) fprintf(stderr, "pthread_mutex_unlock (%s): %s\n", member_name(m), strerror(rc));
    return 0;
}

static void *staff_thread(void *arg)
{
    int m = *(int *)arg;
    msg_fatigue_t notes[MAX_NOTES];

    lock_state();
    while (!state.instance_over) {
        unlock_state();
        int n = read_notifications(m, notes);

        lock_state();
        double now = now_seconds();
        for (int i = 0; i < n; i++)
            record_fatigue(m, &notes[i], now);

        if (check_rotation(m, now)) {
            pthread_check(pthread_cond_broadcast(&state_cond), "pthread_cond_broadcast");
            unlock_state();
            publish_plan();
            lock_state();
            if (state.instance_over) break;
        }

        if (!wait_next_check(m)) return NULL;
    }
    unlock_state();
    return NULL;
}

static void start_staff_threads(void)
{
    for (int m = 0; m < welcome.staff_n; m++) {
        staff_ids[m] = m;
        pthread_check(pthread_create(&staff_threads[m], NULL, staff_thread, &staff_ids[m]),
            "pthread_create");
    }
}

static void join_staff_threads(void)
{
    for (int m = 0; m < welcome.staff_n; m++)
        pthread_check(pthread_join(staff_threads[m], NULL), "pthread_join");
}

// ---- Instances ----

static void drain_fatigue_queue(void)
{
    msg_fatigue_t msg;
    while (receive_fatigue(0, &msg))
        continue;
}

static void start_instance(const msg_instance_t *inst)
{
    printf("[client] received instance: id=%d strategy=%s speed=%d families=%d\n", inst->instance_id,
        strategy_name(inst->strategy), inst->speed, inst->families_n);
    drain_fatigue_queue();

    const int *initial = inst->strategy == STRATEGY_REPUTATION ? reputation_plan : profit_plan;
    lock_state();
    memset(&state, 0, sizeof(state));
    state.strategy = inst->strategy;
    state.speed = inst->speed;
    for (int r = 0; r < NUM_ROLES; r++) {
        state.plan[r] = initial[r] < welcome.staff_n ? initial[r] : NOBODY;
        for (int m = 0; m < MAX_STAFF; m++)
            state.left_at[m][r] = -1;
    }
    unlock_state();

    publish_plan();
    start_staff_threads();
}

static void stop_instance(void)
{
    lock_state();
    state.instance_over = 1;
    pthread_check(pthread_cond_broadcast(&state_cond), "pthread_cond_broadcast");
    unlock_state();

    join_staff_threads();
}

static void end_instance(const msg_instance_done_t *done)
{
    stop_instance();

    lock_state();
    strategy_t strategy = state.strategy;
    unlock_state();

    printf("[client] instance %d (%s) completed: total_time=%.3f score=%s\n", done->instance_id,
        strategy_name(strategy), done->total_families_time, done->average_families_score_review);
}

// ---- Main ----

int main(int argc, char *argv[])
{
    parse_args(argc, argv);
    if (setvbuf(stdout, NULL, _IOLBF, 0) != 0) errExit("setvbuf failed");

    ipc_open();
    send_hello();
    if (!receive_welcome()) {
        ipc_close();
        return 1;
    }

    server_msg_t msg;
    int running = 0;
    for (;;) {
        receive_server_message(&msg);

        switch (msg.mtype) {
        case MSGTYPE_INSTANCE:
            start_instance(&msg.instance);
            running = 1;
            break;
        case MSGTYPE_INSTANCE_DONE:
            end_instance(&msg.done);
            running = 0;
            break;
        case MSGTYPE_END:
            if (running) stop_instance();
            printf("[client] received END (reason %d): shutting down.\n", msg.end.reason);
            ipc_close();
            return 0;
        case MSGTYPE_ERROR:
            printf("[client] received ERROR %d: %s\n", msg.error.code, msg.error.message);
            if (running) stop_instance();
            ipc_close();
            return 1;
        default:
            printf("[client] warning: unexpected message type %ld ignored\n", msg.mtype);
            break;
        }
    }
}