/* ns per operation through the C API, small items, warm cache. args: file reps [only] */
#include "lmdb.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#define CK(x) do{int r_=(x);if(r_){printf("%s: %s\n",#x,mdb_strerror(r_));exit(2);}}while(0)
static double now(void){struct timespec t;clock_gettime(CLOCK_MONOTONIC,&t);return t.tv_sec*1e9+t.tv_nsec;}
enum{N=200000,S=5000};
static unsigned perm[N];
static const char*nm[]={"append","cur_append","sorted_put","rand_put","overwrite","resize","dup_put","dupfix_append","del","get","cur_set","next","next_dup","short_read","short_get_cur","reserve","txn_only","renew_only",0};
static MDB_env*e;static MDB_dbi d;static char path[999];
static unsigned be(unsigned i){return __builtin_bswap32(i);}
static void fresh(unsigned fl){MDB_txn*t;remove(path);CK(mdb_env_create(&e));CK(mdb_env_set_mapsize(e,1u<<29));CK(mdb_env_open(e,path,MDB_NOSUBDIR|MDB_NOSYNC|MDB_WRITEMAP*(getenv("WM")!=0),0644));CK(mdb_txn_begin(e,0,0,&t));CK(mdb_dbi_open(t,0,fl,&d));CK(mdb_txn_commit(t));}
static void done(void){char l[1099];mdb_env_close(e);snprintf(l,1099,"%s-lock",path);remove(path);remove(l);}
static void fill(unsigned n,int per){MDB_txn*t;CK(mdb_txn_begin(e,0,0,&t));for(unsigned i=0;i<n;i++){unsigned k=be(i/per),v[4]={be(i),1,2,3};MDB_val K={4,&k},V={per>1?4:16,v};CK(mdb_put(t,d,&K,&V,0));}CK(mdb_txn_commit(t));}
static double run(int m){MDB_txn*t;MDB_cursor*c;double a=0,b;unsigned i,k,v[6]={0},sum=0;MDB_val K,V;
#define KV(x,n) k=be(x);v[0]=be(i);K.mv_size=4;K.mv_data=&k;V.mv_size=n;V.mv_data=v
#define W(body) CK(mdb_txn_begin(e,0,0,&t));CK(mdb_cursor_open(t,d,&c));a=now();for(i=0;i<N;i++){body;}b=now();mdb_cursor_close(c);CK(mdb_txn_commit(t))
#define R(body) CK(mdb_txn_begin(e,0,MDB_RDONLY,&t));CK(mdb_cursor_open(t,d,&c));a=now();for(i=0;i<N;i++){body;}b=now();mdb_cursor_close(c);mdb_txn_abort(t)
int dup=m==6||m==12?MDB_DUPSORT:m==7?MDB_DUPSORT|MDB_DUPFIXED:0;fresh(dup);
if(m==4||m==5||m==8)fill(N,1);if(m>=9)fill(m==12?N:S,m==12?50:1);
switch(m){
case 0:W(KV(i,16);CK(mdb_put(t,d,&K,&V,MDB_APPEND)));break;
case 1:W(KV(i,16);CK(mdb_cursor_put(c,&K,&V,MDB_APPEND)));break;
case 2:W(KV(i,16);CK(mdb_put(t,d,&K,&V,0)));break;
case 3:W(KV(perm[i],16);CK(mdb_put(t,d,&K,&V,0)));break;
case 4:W(KV(perm[i],16);CK(mdb_put(t,d,&K,&V,0)));break;
case 5:W(KV(perm[i],20);CK(mdb_put(t,d,&K,&V,0)));break;
case 6:W(KV(i/50,4);CK(mdb_put(t,d,&K,&V,0)));break;
case 7:W(KV(i/50,4);CK(mdb_put(t,d,&K,&V,MDB_APPENDDUP)));break;
case 8:W(KV(perm[i],0);CK(mdb_del(t,d,&K,0)));break;
case 9:R(KV(perm[i]%S,0);CK(mdb_get(t,d,&K,&V));sum+=*(unsigned char*)V.mv_data);break;
case 10:R(KV(perm[i]%S,0);CK(mdb_cursor_get(c,&K,&V,MDB_SET_RANGE));sum+=*(unsigned char*)V.mv_data);break;
case 11:R(if(mdb_cursor_get(c,&K,&V,MDB_NEXT))CK(mdb_cursor_get(c,&K,&V,MDB_FIRST));sum+=*(unsigned char*)V.mv_data);break;
case 12:R(if(mdb_cursor_get(c,&K,&V,MDB_NEXT))CK(mdb_cursor_get(c,&K,&V,MDB_FIRST));sum+=*(unsigned char*)V.mv_data);break;
case 13:a=now();for(i=0;i<N;i++){KV(perm[i]%S,0);CK(mdb_txn_begin(e,0,MDB_RDONLY,&t));CK(mdb_get(t,d,&K,&V));sum+=*(unsigned char*)V.mv_data;mdb_txn_abort(t);}b=now();break;
case 14:CK(mdb_txn_begin(e,0,MDB_RDONLY,&t));CK(mdb_cursor_open(t,d,&c));mdb_txn_reset(t);a=now();for(i=0;i<N;i++){KV(perm[i]%S,0);CK(mdb_txn_renew(t));CK(mdb_cursor_renew(t,c));CK(mdb_cursor_get(c,&K,&V,MDB_SET));sum+=*(unsigned char*)V.mv_data;mdb_txn_reset(t);}b=now();mdb_cursor_close(c);mdb_txn_abort(t);break;
case 16:a=now();for(i=0;i<N;i++){CK(mdb_txn_begin(e,0,MDB_RDONLY,&t));mdb_txn_abort(t);}b=now();break;
case 17:CK(mdb_txn_begin(e,0,MDB_RDONLY,&t));mdb_txn_reset(t);a=now();for(i=0;i<N;i++){CK(mdb_txn_renew(t));mdb_txn_reset(t);}b=now();mdb_txn_abort(t);break;
default:W(KV(i,16);CK(mdb_put(t,d,&K,&V,MDB_RESERVE));memcpy(V.mv_data,v,16));
}
done();if(sum==12345)puts("");return (b-a)/N;}
#ifdef __APPLE__
#include <signal.h>
#include <sys/time.h>
#include <sys/ucontext.h>
#include <mach-o/dyld.h>
static unsigned long pcs[1<<17]; static volatile int npc; volatile int prof_on;
static void onprof(int s,siginfo_t*i,void*u){ if(npc<(1<<17)) pcs[npc++]=(unsigned long)((ucontext_t*)u)->uc_mcontext->__ss.__pc; }
static void dumpprof(void){ struct itimerval z={{0,0},{0,0}}; setitimer(ITIMER_PROF,&z,0); FILE*f=fopen(getenv("MB_PROF"),"w"); long sl=_dyld_get_image_vmaddr_slide(0); for(int i=0;i<npc;i++) fprintf(f,"%lx\n",pcs[i]-sl); fclose(f); }
__attribute__((constructor)) static void startprof(void){ if(!getenv("MB_PROF")) return; struct sigaction a={0}; a.sa_sigaction=onprof; a.sa_flags=SA_SIGINFO|SA_RESTART; sigaction(SIGPROF,&a,0); struct itimerval t={{0,1000},{0,1000}}; setitimer(ITIMER_PROF,&t,0); atexit(dumpprof); }
#endif
int main(int ac,char**av){int reps=atoi(av[2]);unsigned x=7;snprintf(path,999,"%s",av[1]);for(int i=0;i<N;i++)perm[i]=i;for(int i=N-1;i>0;i--){x=x*1103515245+12345;int j=(x>>8)%(i+1);unsigned q=perm[i];perm[i]=perm[j];perm[j]=q;}
for(int m=0;nm[m];m++){if(ac>3&&strcmp(av[3],nm[m]))continue;double best=1e18;for(int r=0;r<reps;r++){double y=run(m);if(y<best)best=y;}printf("%s %.1f\n",nm[m],best);}}
