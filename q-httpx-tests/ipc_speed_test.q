/ ipc_speed_test.q — benchmark q IPC (hopen) to the achest daemon
/
/ Prerequisites:
/   1. Start the daemon in IPC mode (from repo root):
/        ACHEST_DAEMON_IPC=1 python3 achest-kdb-q/achest_daemon.py --port 9999
/   2. Run with a licensed kdb+/q:
/        q ipc_speed_test.q [symbol] [reps]
/   e.g.   q ipc_speed_test.q BTCUSDT 20
/
/ Notes:
/   * The daemon proxies each request to the external backend
/     (http://46.225.46.174:8001 by default), so measured latency includes
/     q IPC overhead + daemon processing + external HTTP round-trip.
/   * Uses a single persistent hopen connection (keepalive) across all reps.

\l ../achest-kdb-q/achest.q

sym:`$[2>count .z.x;`BTCUSDT;`$.z.x 2]
reps:$[3>count .z.x;10;"I"$ .z.x 3]
st:2026.10.01; en:2026.10.06; res:`daily; prov:`auto

-1 "═══ q IPC speed test (hopen -> achest daemon) ═══";
-1 "  symbol:  ", string sym;
-1 "  reps:    ", string reps;
-1 "  range:   ", string st, " to ", string en, " (", string res, ")";
-1 "  daemon:  localhost:9999 (IPC mode)";

h:.achest.ipcConnect[`localhost; 9999];
-1 "  connected: ", string h;

/ ── warmup (1 request, not timed) ────────────────────────────────────
-1 "  warming up ...";
w:.achest.ipcFetch[h; sym; st; en; res; prov];
-1 "    warmup rows: ", string[count w], "  (sample: ", string[first w], ")";

/ ── timed sequential reps over one persistent IPC connection ─────────
-1 "  running ", string reps, " sequential IPC requests ...";
t0:.z.p;
results: reps # 0N;
results: {.achest.ipcFetch[h; sym; st; en; res; prov]} each til reps;
elapsed:`long$((.z.p - t0) % 1000000);   / ms

rows: count first results;
avgMs:`float$ elapsed % reps;
reqPerSec:`float$ (reps * 1000) % elapsed;

-1 "  elapsed:   ", string elapsed, " ms";
-1 "  avg/req:   ", string[avgMs], " ms";
-1 "  req/sec:   ", string[reqPerSec];
-1 "  rows/req:  ", string rows;
-1 "  total rows:", string[reps * rows];

.achest.ipcClose[h];
-1 "  connection closed.";
-1 "═══ done ═══";
