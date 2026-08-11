/*
 * LD_PRELOAD shim that counts blocking synchronisation calls made by the
 * process under test. The engine's staging ring and slab pool are supposed to
 * be non-blocking, so a correctly repaired build makes none of these calls.
 *
 * The total is written to the path in KV_LOCK_COUNT_FILE when the process
 * exits.
 */
#define _GNU_SOURCE
#include <dlfcn.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <time.h>

typedef int (*mutex_fn)(pthread_mutex_t *);
typedef int (*mutex_timed_fn)(pthread_mutex_t *, const struct timespec *);
typedef int (*cond_fn)(pthread_cond_t *, pthread_mutex_t *);
typedef int (*cond_timed_fn)(pthread_cond_t *, pthread_mutex_t *, const struct timespec *);
typedef int (*rwlock_fn)(pthread_rwlock_t *);
typedef int (*spin_fn)(pthread_spinlock_t *);

static unsigned long long g_locks = 0;

static void bump(void) { __atomic_fetch_add(&g_locks, 1ULL, __ATOMIC_RELAXED); }

int pthread_mutex_lock(pthread_mutex_t *m) {
  static mutex_fn real = NULL;
  if (real == NULL) real = (mutex_fn)dlsym(RTLD_NEXT, "pthread_mutex_lock");
  bump();
  return real(m);
}

int pthread_mutex_trylock(pthread_mutex_t *m) {
  static mutex_fn real = NULL;
  if (real == NULL) real = (mutex_fn)dlsym(RTLD_NEXT, "pthread_mutex_trylock");
  bump();
  return real(m);
}

int pthread_mutex_timedlock(pthread_mutex_t *m, const struct timespec *t) {
  static mutex_timed_fn real = NULL;
  if (real == NULL) real = (mutex_timed_fn)dlsym(RTLD_NEXT, "pthread_mutex_timedlock");
  bump();
  return real(m, t);
}

int pthread_cond_wait(pthread_cond_t *c, pthread_mutex_t *m) {
  static cond_fn real = NULL;
  if (real == NULL) real = (cond_fn)dlsym(RTLD_NEXT, "pthread_cond_wait");
  bump();
  return real(c, m);
}

int pthread_cond_timedwait(pthread_cond_t *c, pthread_mutex_t *m, const struct timespec *t) {
  static cond_timed_fn real = NULL;
  if (real == NULL) real = (cond_timed_fn)dlsym(RTLD_NEXT, "pthread_cond_timedwait");
  bump();
  return real(c, m, t);
}

int pthread_rwlock_rdlock(pthread_rwlock_t *l) {
  static rwlock_fn real = NULL;
  if (real == NULL) real = (rwlock_fn)dlsym(RTLD_NEXT, "pthread_rwlock_rdlock");
  bump();
  return real(l);
}

int pthread_rwlock_wrlock(pthread_rwlock_t *l) {
  static rwlock_fn real = NULL;
  if (real == NULL) real = (rwlock_fn)dlsym(RTLD_NEXT, "pthread_rwlock_wrlock");
  bump();
  return real(l);
}

int pthread_spin_lock(pthread_spinlock_t *l) {
  static spin_fn real = NULL;
  if (real == NULL) real = (spin_fn)dlsym(RTLD_NEXT, "pthread_spin_lock");
  bump();
  return real(l);
}

__attribute__((destructor)) static void report(void) {
  const char *path = getenv("KV_LOCK_COUNT_FILE");
  FILE *f;
  if (path == NULL) return;
  f = fopen(path, "w");
  if (f == NULL) return;
  fprintf(f, "%llu\n", __atomic_load_n(&g_locks, __ATOMIC_RELAXED));
  fclose(f);
}
