/ ipc_native_bench.q - verify native q tables over IPC and measure latency
/ Usage:
/   1. ACHEST_DAEMON_IPC=1 ACHEST_DAEMON_LOCAL=1 python3 achest-kdb-q/achest_daemon.py --port 9999
/   2. q q-daemon-tests/ipc_native_bench.q
/ Layers measured (ms):
/   cold      - daemon fetches from providers
/   daemon    - daemon cache hit (in-q cache bypassed, one IPC round trip)
/   q-cache   - answered from q memory, no IPC at all

\l achest-kdb-q/achest.q

ms:{`float$(.z.p-x)%1000000}
reps:200

h:.achest.ipcConnect[`localhost;9999]
st:2025.01.02; en:2025.01.10

-1 "== native table check ==";
.achest.cacheClear[];
t0:.z.p; r:.achest.ipcFetch[h;`AAPL;st;en;`daily;`auto]; cold:ms t0;
-1 "type (98=table): ",string type r;
-1 "cols: "," " sv string cols r;
-1 "rows: ",string count r;
show 3#r;

-1 "== multi-symbol ==";
m:.achest.ipcFetch[h;`AAPL`MSFT;st;en;`daily;`auto];
-1 "rows: ",string[count m]," symbols: "," " sv string distinct m`symbol;

-1 "== latency ==";
-1 "cold fetch          : ",string[cold]," ms";

/ daemon cache hit: clear the q cache each rep so every call crosses IPC
t0:.z.p;
do[reps; .achest.cacheClear[]; h (`fetch;`AAPL;st;en;`daily;`auto)];
-1 "daemon cache (IPC) : ",string[(ms t0)%reps]," ms/call";

/ q in-process cache hit
.achest.ipcFetch[h;`AAPL;st;en;`daily;`auto];
t0:.z.p;
do[reps*50; .achest.ipcFetch[h;`AAPL;st;en;`daily;`auto]];
-1 "q cache (in-memory) : ",string[(ms t0)%reps*50]," ms/call";
-1 "stats: ",.Q.s1 .achest.cacheStats[];

hclose h;
exit 0
