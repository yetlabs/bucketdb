// Loads bucketdb and checks that nothing acknowledged is lost, doubled or out of
// order: parallel writers and readers over Postgres and Redis, on one or more
// sidecars, while the bucket is slow, refuses PUTs or loses their answers, and while
// sidecars are killed. It starts a MinIO of its own, in a temporary directory.
//
//	go run .                          every scenario, at once
//	go run . -name mine -sidecars 2   one scenario, from the flags
//
// What it checks at the end, through a new sidecar and an export: every
// acknowledged row is there once; balances equal their ledger; a hash chain has no
// gap and follows real time; counters add up; no batch is there in part; nothing of
// a rolled back transaction was ever seen; no child lacks its parent; no group is
// over its limit; PRAGMA integrity_check.
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/redis/go-redis/v9"
)

var (
	name                    = flag.String("name", "", "run one scenario, under this name, from the other flags")
	bin                     = flag.String("bin", "../../target/release/bucketdb", "the binary")
	minio                   = flag.String("minio", "", "endpoint of a running MinIO (user stressroot, password stresssecret, bucket stress); one is started when unset")
	base                    = flag.Int("port", 21000, "first port")
	nside                   = flag.Int("sidecars", 1, "sidecars serving the database")
	dur                     = flag.Duration("dur", 20*time.Second, "how long to write")
	latency                 = flag.Duration("latency", 0, "added to each S3 request")
	drop                    = flag.Float64("drop", 0, "probability a manifest PUT that landed loses its response")
	err503                  = flag.Float64("err503", 0, "probability a PUT is refused with 503, not applied")
	refused, proxyErrs      int64
	crash                   = flag.Duration("crash", 0, "kill -9 a sidecar this often")
	geterr                  = flag.Float64("geterr", 0, "probability a GET is refused with 503")
	outage                  = flag.Duration("outage", 0, "the bucket answers nothing but 503 this long, a quarter of the time")
	sideenv                 = flag.String("sideenv", "", "more of the sidecars' environment: K=V,K=V ({dir} is a directory of the sidecar's own)")
	getRefused, downRefused int64
	started                 = time.Now()
	crashall                = flag.Bool("crashall", false, "with -crash: kill every sidecar at once")
	compact                 = flag.Int("compact", 20, "BUCKETDB_COMPACT_SEGMENTS")
	scale                   = flag.Int("scale", 1, "workers multiplier")
	dir                     = flag.String("dir", "", "where logs and files go; a temporary directory when unset")
	direct                  = flag.Bool("direct", false, "no proxy")
	think                   = flag.Duration("think", 10*time.Millisecond, "mean pause between operations")
	only                    = flag.String("only", "", "comma list of workloads")
	bad                     int64
	dropped                 int64
	inflight                int64
)

func violation(f string, a ...any) {
	if atomic.AddInt64(&bad, 1) <= 25 {
		fmt.Printf("  VIOLATION "+f+"\n", a...)
	}
}

// ---- S3 proxy: latency, and lost responses.
func proxy(addr string) {
	tr := &http.Transport{MaxIdleConnsPerHost: 256, MaxIdleConns: 0, IdleConnTimeout: 500 * time.Millisecond}
	h := func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt64(&reqs, 1)
		body, _ := io.ReadAll(r.Body)
		if *latency > 0 {
			time.Sleep(*latency/2 + time.Duration(rand.Int63n(int64(*latency))))
		}
		if on := atomic.LoadInt64(&inflight) == 1; on && *outage > 0 && time.Since(started)%(4**outage) < *outage {
			atomic.AddInt64(&downRefused, 1)
			w.WriteHeader(503)
			return
		} else if on && *geterr > 0 && r.Method == "GET" && rand.Float64() < *geterr {
			atomic.AddInt64(&getRefused, 1)
			w.WriteHeader(503)
			return
		}
		if *err503 > 0 && r.Method == "PUT" && atomic.LoadInt64(&inflight) == 1 && rand.Float64() < *err503 {
			atomic.AddInt64(&refused, 1)
			w.WriteHeader(503)
			return
		}
		q, _ := http.NewRequest(r.Method, *minio+r.URL.RequestURI(), bytes.NewReader(body))
		q.Header = r.Header.Clone()
		q.Host = r.Host                          // signed
		q.Header["Idempotency-Key"] = []string{} // not sent; Go may resend on a dead pooled connection
		res, err := tr.RoundTrip(q)
		if err != nil {
			if atomic.AddInt64(&proxyErrs, 1) <= 3 {
				fmt.Printf("  (harness: proxy to MinIO: %v)\n", err)
			}
			w.WriteHeader(503)
			return
		}
		defer res.Body.Close()
		if *drop > 0 && r.Method == "PUT" && strings.HasSuffix(r.URL.Path, "/manifest.json") && res.StatusCode == 200 && atomic.LoadInt64(&inflight) == 1 && rand.Float64() < *drop {
			atomic.AddInt64(&dropped, 1)
			c, _, _ := w.(http.Hijacker).Hijack()
			c.Close()
			return
		}
		for k, v := range res.Header {
			w.Header()[k] = v
		}
		w.WriteHeader(res.StatusCode)
		io.Copy(w, res.Body)
	}
	srv := &http.Server{Addr: addr, Handler: http.HandlerFunc(h), ConnState: func(_ net.Conn, st http.ConnState) {
		if st == http.StateNew {
			atomic.AddInt64(&newConns, 1)
		}
	}}
	go func() { panic(srv.ListenAndServe()) }()
}

// ---- sidecars
type side struct {
	mu  sync.Mutex
	cmd *exec.Cmd
	i   int
}

func (s *side) pg() string {
	return fmt.Sprintf("postgres://postgres@127.0.0.1:%d/%s?sslmode=disable", *base+1+2*s.i, *name)
}
func (s *side) redis() string { return fmt.Sprintf("127.0.0.1:%d", *base+2+2*s.i) }
func env(endpoint string) []string {
	return append(os.Environ(), "BUCKETDB_S3_ENDPOINT="+endpoint, "AWS_ACCESS_KEY_ID=stressroot", "AWS_SECRET_ACCESS_KEY=stresssecret",
		fmt.Sprintf("BUCKETDB_COMPACT_SEGMENTS=%d", *compact), "BUCKETDB_MAX_CONNECTIONS=256")
}
func (s *side) start(endpoint string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	lf, _ := os.OpenFile(filepath.Join(*dir, fmt.Sprintf("%s-side%d.log", *name, s.i)), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	c := exec.Command(*bin, "serve", "--create", "--port", fmt.Sprint(*base+1+2*s.i), "--redis-port", fmt.Sprint(*base+2+2*s.i),
		"--dir", filepath.Join(*dir, fmt.Sprintf("%s-side%d", *name, s.i)), "s3://stress/"+*name)
	c.Env, c.Stdout, c.Stderr = env(endpoint), lf, lf
	for _, kv := range strings.Split(*sideenv, ",") {
		if kv != "" {
			c.Env = append(c.Env, strings.ReplaceAll(kv, "{dir}", filepath.Join(*dir, fmt.Sprintf("%s-own%d", *name, s.i))))
		}
	}
	if err := c.Start(); err != nil {
		panic(err)
	}
	s.cmd = c
	for i := 0; i < 100; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		conn, err := pgx.Connect(ctx, s.pg())
		cancel()
		if err == nil {
			conn.Close(context.Background())
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	violation("sidecar %d did not come up", s.i)
}
func (s *side) kill() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cmd.Process.Signal(syscall.SIGKILL)
	s.cmd.Wait()
}

// ---- stats
type stat struct {
	mu                               sync.Mutex
	ok, retry, ambig, failed, locked int
	lat                              []time.Duration
	errs                             map[string]int
}

var stats = map[string]*stat{}

func (s *stat) err(e error) {
	m := e.Error()
	if len(m) > 110 {
		m = m[:110]
	}
	s.mu.Lock()
	s.errs[m]++
	s.mu.Unlock()
}

func code(e error) string {
	var p *pgconn.PgError
	if errors.As(e, &p) {
		return p.Code
	}
	return ""
}

type res int

const (
	acked res = iota
	unknown
	giveup
)

// conn that reconnects
type client struct {
	s *side
	c *pgx.Conn
}

func (c *client) get() *pgx.Conn {
	for c.c == nil || c.c.IsClosed() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		n, err := pgx.Connect(ctx, c.s.pg())
		cancel()
		if err == nil {
			c.c = n
			break
		}
		if time.Now().After(stop.Add(10 * time.Second)) {
			return nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	return c.c
}

var stop time.Time

// tx runs f in a transaction, again on 40001. unknown: the commit's fate is not known.
func (c *client) tx(st *stat, f func(tx pgx.Tx) error) res {
	ctx := context.Background()
	t0 := time.Now()
	for try := 0; ; try++ {
		conn := c.get()
		if conn == nil {
			return giveup
		}
		tx, err := conn.Begin(ctx)
		atCommit := false
		if err == nil {
			if err = f(tx); err == nil {
				atCommit = true
				err = tx.Commit(ctx)
			} else {
				tx.Rollback(ctx)
			}
		}
		if err == nil {
			st.mu.Lock()
			st.ok++
			st.lat = append(st.lat, time.Since(t0))
			st.mu.Unlock()
			return acked
		}
		if errors.Is(err, errSkip) {
			return giveup
		}
		if code(err) == "40001" {
			st.mu.Lock()
			st.retry++
			st.mu.Unlock()
			if time.Now().After(stop.Add(15 * time.Second)) {
				return giveup
			}
			time.Sleep(time.Duration(rand.Intn(1+5*min(try+1, 10))) * time.Millisecond)
			continue
		}
		if code(err) == "55P03" {
			st.mu.Lock()
			st.locked++
			st.mu.Unlock()
			if time.Now().After(stop.Add(15 * time.Second)) {
				return giveup
			}
			time.Sleep(time.Duration(1+rand.Intn(10)) * time.Millisecond)
			continue
		}
		st.err(err)
		st.mu.Lock()
		if atCommit {
			st.ambig++
		} else {
			st.failed++
		}
		st.mu.Unlock()
		if atCommit {
			return unknown
		}
		if code(err) == "23505" {
			return unknown // the caller's own earlier try landed
		}
		if time.Now().After(stop.Add(5 * time.Second)) {
			return giveup
		}
		time.Sleep(20 * time.Millisecond)
	}
}

const accounts, initial, pairs = 40, 1000, 8

// errSkip ends a transaction that met an error it expected: rolled back, not run again.
var errSkip = errors.New("skip")

// skip is errSkip for a constraint the workload means to hit.
func skip(err error) error {
	if c := code(err); c == "23503" || c == "23505" {
		return errSkip
	}
	return err
}

// batch is a set of rows put, and later deleted, in one transaction each.
type batch struct {
	n        int64
	put, del res
	deleted  bool
}

type rec struct {
	n          int
	start, end time.Time
}

func h(prev, who string) string {
	x := sha256.Sum256([]byte(prev + "|" + who))
	return hex.EncodeToString(x[:8])
}

// startMinio serves a new directory and makes the bucket; stop ends it.
func startMinio(addr string) (stop func()) {
	c := exec.Command("minio", "server", "--address", addr, filepath.Join(*dir, "minio"))
	c.Env = append(os.Environ(), "MINIO_ROOT_USER=stressroot", "MINIO_ROOT_PASSWORD=stresssecret")
	if err := c.Start(); err != nil {
		log.Fatal(err)
	}
	stop = func() {
		c.Process.Kill()
		c.Wait()
	}
	*minio = "http://" + addr
	var out []byte
	for i := 0; i < 100; i++ {
		mk := exec.Command(*bin, "create", "s3://stress/bucket")
		mk.Env = env(*minio)
		var err error
		if out, err = mk.CombinedOutput(); err == nil {
			return stop
		}
		time.Sleep(100 * time.Millisecond)
	}
	stop()
	log.Fatalf("MinIO on %s: %s", addr, out)
	return nil
}

// scenarios run at once, each a process on a database and ports of its own.
var scenarios = [][]string{
	{"-name", "one-sidecar", "-sidecars", "1", "-direct"},
	{"-name", "three-sidecars", "-sidecars", "3", "-latency", "10ms"},
	{"-name", "crashes", "-sidecars", "3", "-direct", "-crash", "1500ms"},
	{"-name", "refused-puts", "-sidecars", "2", "-err503", "0.005"},
	{"-name", "lost-answers", "-sidecars", "2", "-drop", "0.01"},
	{"-name", "failed-reads", "-sidecars", "2", "-geterr", "0.01", "-sideenv", "BUCKETDB_CACHE_MB=0"},
	{"-name", "outages", "-sidecars", "2", "-outage", "1500ms"},
	{"-name", "small-caches", "-sidecars", "3", "-direct", "-compact", "5",
		"-sideenv", "BUCKETDB_CACHE_MB=0,BUCKETDB_GRACE_SECONDS=2,BUCKETDB_DISK_CACHE_DIR={dir},BUCKETDB_DISK_CACHE_MB=1"},
	{"-name", "blackouts", "-sidecars", "2", "-direct", "-crash", "2s", "-crashall"},
	{"-name", "everything", "-sidecars", "3", "-latency", "3ms", "-err503", "0.003", "-drop", "0.005", "-crash", "3s"},
}

func runAll() bool {
	self, err := os.Executable()
	if err != nil {
		log.Fatal(err)
	}
	var wg sync.WaitGroup
	outs, errs := make([][]byte, len(scenarios)), make([]error, len(scenarios))
	for i, args := range scenarios {
		// Five at once: more would run the machine out of local ports.
		if i > 0 && i%5 == 0 {
			wg.Wait()
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			args := append([]string{"-bin", *bin, "-minio", *minio, "-dir", *dir, "-dur", dur.String(),
				"-think", think.String(), "-port", fmt.Sprint(*base + 100*i)}, args...)
			outs[i], errs[i] = exec.Command(self, args...).CombinedOutput()
		}()
	}
	wg.Wait()
	ok := true
	for i := range scenarios {
		fmt.Printf("%s\n", outs[i])
		ok = ok && errs[i] == nil
	}
	return ok
}

func main() {
	flag.Parse()
	os.Exit(run())
}

func run() int {
	if *dir == "" {
		d, err := os.MkdirTemp("", "bucketdb-stress-")
		if err != nil {
			log.Fatal(err)
		}
		*dir = d
		fmt.Println("logs in", d)
	}
	if *minio == "" {
		defer startMinio(fmt.Sprintf("127.0.0.1:%d", *base-1))()
	}
	if *name == "" {
		if !runAll() {
			return 1
		}
		return 0
	}
	ctx := context.Background()
	pep := fmt.Sprintf("127.0.0.1:%d", *base)
	proxy(pep)
	ep := "http://" + pep
	if *direct {
		ep = *minio
	}
	var sides []*side
	for i := 0; i < *nside; i++ {
		s := &side{i: i}
		s.start(ep)
		sides = append(sides, s)
	}
	defer func() {
		for _, s := range sides {
			s.kill()
		}
	}()
	c0, err := pgx.Connect(ctx, sides[0].pg())
	if err != nil {
		panic(err)
	}
	pad := strings.Repeat("x", 3000)
	for _, q := range []string{
		`CREATE TABLE log(id text primary key, w int not null, seq int not null, payload text)`,
		`CREATE INDEX log_w ON log(w, seq)`,
		`CREATE TABLE acct(id int primary key, bal bigint not null)`,
		`CREATE TABLE xfer(id text primary key, a int, b int, amt bigint)`,
		`CREATE TABLE chain(n int primary key, who text unique, hash text)`,
		`CREATE TABLE skew(id int primary key, v int, pad text)`,
		`CREATE TABLE batch(id text primary key, b text not null, pad text)`,
		`CREATE INDEX batch_b ON batch(b)`,
		`CREATE TABLE parent(id int primary key)`,
		`CREATE TABLE child(id text primary key, parent_id int not null references parent(id))`,
		`CREATE INDEX child_parent ON child(parent_id)`,
		`CREATE TABLE slot(id text primary key, g int not null)`,
		`CREATE INDEX slot_g ON slot(g)`,
		`CREATE TABLE ctr(id int primary key, v bigint not null)`,
		`INSERT INTO ctr(id,v) VALUES (0,0),(1,0),(2,0),(3,0)`,
		`INSERT INTO chain VALUES (0,'genesis','00')`,
	} {
		if _, err := c0.Exec(ctx, q); err != nil {
			panic(q + ": " + err.Error())
		}
	}
	tx, _ := c0.Begin(ctx)
	for i := 0; i < accounts; i++ {
		tx.Exec(ctx, `INSERT INTO acct(id,bal) VALUES ($1,$2)`, i, initial)
	}
	for i := 0; i < pairs*2; i++ {
		tx.Exec(ctx, `INSERT INTO skew(id,v,pad) VALUES ($1,1,$2)`, i, pad)
	}
	if err := tx.Commit(ctx); err != nil {
		panic(err)
	}
	c0.Close(ctx)
	time.Sleep(1200 * time.Millisecond) // staleness
	atomic.StoreInt64(&inflight, 1)

	stop = time.Now().Add(*dur)
	var wg sync.WaitGroup
	var mu sync.Mutex
	logAck, logUnk := map[string]bool{}, map[string]bool{}
	xAck, xUnk := map[string]bool{}, map[string]bool{}
	chAck := map[string]rec{}
	chUnk := map[string]bool{}
	setAck, setUnk := map[string]string{}, map[string]bool{}
	var incAck, incUnk int64
	ghosts := int64(0)
	batches := map[string]*batch{}
	ctrAck, ctrUnk, ctrSeen := map[int]int64{}, map[int]int64{}, map[[2]int64]bool{}
	watchAck, watchUnk := map[string]int64{}, map[string]int64{}
	count := func(st *stat, err error) {
		st.mu.Lock()
		if err == nil {
			st.ok++
		} else {
			st.failed++
		}
		st.mu.Unlock()
		if err != nil {
			st.err(err)
		}
	}
	spawn := func(kind string, n int, f func(id int, c *client, st *stat)) {
		if *only != "" && !strings.Contains(","+*only+",", ","+kind+",") {
			return
		}
		st := &stat{errs: map[string]int{}}
		stats[kind] = st
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				c := &client{s: sides[i%len(sides)]}
				f(i, c, st)
				if c.c != nil {
					c.c.Close(ctx)
				}
			}()
		}
	}
	live := func() bool {
		if *think > 0 {
			time.Sleep(time.Duration(rand.Int63n(2 * int64(*think))))
		}
		return time.Now().Before(stop)
	}
	k := *scale

	spawn("append", 6*k, func(w int, c *client, st *stat) {
		for seq := 0; live(); seq++ {
			id := fmt.Sprintf("%d-%d", w, seq)
			r := c.tx(st, func(tx pgx.Tx) error {
				_, err := tx.Exec(ctx, `INSERT INTO log(id,w,seq,payload) VALUES ($1,$2,$3,$4)`, id, w, seq, pad[:200+rand.Intn(600)])
				if code(err) == "23505" {
					atomic.AddInt64(&ghosts, 1) // told 40001/failed, yet it had committed
				}
				return err
			})
			mu.Lock()
			if r == acked {
				logAck[id] = true
			} else {
				logUnk[id] = true
			}
			mu.Unlock()
			if r == acked && seq%5 == 0 { // read your write, same sidecar
				if conn := c.get(); conn != nil {
					var n int64
					if err := conn.QueryRow(ctx, `SELECT count(*) FROM log WHERE id=$1`, id).Scan(&n); err == nil && n != 1 {
						violation("read-your-writes: %s acked, then not seen on the same sidecar", id)
					} else if err == nil {
						atomic.AddInt64(&ryw, 1)
					}
				}
			}
		}
	})
	spawn("transfer", 6*k, func(w int, c *client, st *stat) {
		for i := 0; live(); i++ {
			id := fmt.Sprintf("%d-%d", w, i)
			a, b := rand.Intn(accounts), rand.Intn(accounts-1)
			if b >= a {
				b++
			}
			amt := int64(1 + rand.Intn(50))
			r := c.tx(st, func(tx pgx.Tx) error {
				var x, y int64
				if err := tx.QueryRow(ctx, `SELECT bal FROM acct WHERE id=$1`, a).Scan(&x); err != nil {
					return err
				}
				if err := tx.QueryRow(ctx, `SELECT bal FROM acct WHERE id=$1`, b).Scan(&y); err != nil {
					return err
				}
				if _, err := tx.Exec(ctx, `UPDATE acct SET bal=$1 WHERE id=$2`, x-amt, a); err != nil {
					return err
				}
				if _, err := tx.Exec(ctx, `UPDATE acct SET bal=$1 WHERE id=$2`, y+amt, b); err != nil {
					return err
				}
				_, err := tx.Exec(ctx, `INSERT INTO xfer(id,a,b,amt) VALUES ($1,$2,$3,$4)`, id, a, b, amt)
				return err
			})
			mu.Lock()
			if r == acked {
				xAck[id] = true
			} else {
				xUnk[id] = true
			}
			mu.Unlock()
		}
	})
	spawn("chain", 4*k, func(w int, c *client, st *stat) {
		for i := 0; live(); i++ {
			who := fmt.Sprintf("%d-%d", w, i)
			var n int
			start := time.Now()
			r := c.tx(st, func(tx pgx.Tx) error {
				var prev string
				if err := tx.QueryRow(ctx, `SELECT n, hash FROM chain ORDER BY n DESC LIMIT 1`).Scan(&n, &prev); err != nil {
					return err
				}
				n++
				_, err := tx.Exec(ctx, `INSERT INTO chain(n,who,hash) VALUES ($1,$2,$3)`, n, who, h(prev, who))
				if code(err) == "23505" {
					atomic.AddInt64(&ghosts, 1)
				}
				return err
			})
			mu.Lock()
			if r == acked {
				chAck[who] = rec{n, start, time.Now()}
			} else {
				chUnk[who] = true
			}
			mu.Unlock()
		}
	})
	spawn("skew", 4*k, func(w int, c *client, st *stat) {
		for i := 0; live(); i++ {
			p := rand.Intn(pairs) * 2
			me := p + rand.Intn(2)
			c.tx(st, func(tx pgx.Tx) error {
				var s int64
				if err := tx.QueryRow(ctx, `SELECT sum(v) FROM skew WHERE id IN ($1,$2)`, p, p+1).Scan(&s); err != nil {
					return err
				}
				if s < 1 {
					violation("write skew: pair %d sums to %d", p, s)
				}
				v := 1
				if s == 2 {
					v = 0
				}
				_, err := tx.Exec(ctx, `UPDATE skew SET v=$1 WHERE id=$2`, v, me)
				return err
			})
		}
	})
	// Batches of rows put in one transaction (one in ten too big for SQLite's cache,
	// so it spills), with a savepoint rolled back inside, and deleted whole later.
	spawn("batch", 2*k, func(w int, c *client, st *stat) {
		const put = `INSERT INTO batch(id,b,pad) VALUES ($1,$2,$3)`
		var mine []string
		for i := 0; live(); i++ {
			bid := fmt.Sprintf("b%d-%d", w, i)
			n := 20
			if i%10 == 9 {
				n = 900
			}
			r := c.tx(st, func(tx pgx.Tx) error {
				for j := 0; j < n; j++ {
					if _, err := tx.Exec(ctx, put, fmt.Sprintf("%s-%d", bid, j), bid, pad); err != nil {
						return err
					}
				}
				sp, err := tx.Begin(ctx)
				if err != nil {
					return err
				}
				if _, err := sp.Exec(ctx, put, bid+"-ghost", "ghost", "x"); err != nil {
					return err
				}
				if err := sp.Rollback(ctx); err != nil {
					return err
				}
				_, err = tx.Exec(ctx, put, bid+"-last", bid, "x")
				return err
			})
			mu.Lock()
			batches[bid] = &batch{n: int64(n + 1), put: r}
			mu.Unlock()
			if r == acked {
				mine = append(mine, bid)
			}
			if len(mine) > 2 {
				old := mine[0]
				mine = mine[1:]
				r := c.tx(st, func(tx pgx.Tx) error {
					_, err := tx.Exec(ctx, `DELETE FROM batch WHERE b=$1`, old)
					return err
				})
				mu.Lock()
				batches[old].deleted, batches[old].del = true, r
				mu.Unlock()
			}
		}
	})
	// Consistency: a child never outlives its parent, though one sidecar adds the
	// child while another deletes the parent.
	spawn("fk", 3*k, func(w int, c *client, st *stat) {
		for i := 0; live(); i++ {
			p := rand.Intn(20)
			switch rand.Intn(4) {
			case 0:
				c.tx(st, func(tx pgx.Tx) error {
					_, err := tx.Exec(ctx, `INSERT INTO parent(id) VALUES ($1)`, p)
					return skip(err)
				})
			case 1:
				c.tx(st, func(tx pgx.Tx) error {
					if _, err := tx.Exec(ctx, `DELETE FROM child WHERE parent_id=$1`, p); err != nil {
						return err
					}
					_, err := tx.Exec(ctx, `DELETE FROM parent WHERE id=$1`, p)
					return skip(err)
				})
			default:
				c.tx(st, func(tx pgx.Tx) error {
					_, err := tx.Exec(ctx, `INSERT INTO child(id,parent_id) VALUES ($1,$2)`, fmt.Sprintf("%d-%d", w, i), p)
					return skip(err)
				})
			}
		}
	})
	// Isolation, phantoms: count a group's rows, add one only under the limit.
	spawn("phantom", 3*k, func(w int, c *client, st *stat) {
		for i := 0; live(); i++ {
			g := rand.Intn(30)
			c.tx(st, func(tx pgx.Tx) error {
				var n int64
				if err := tx.QueryRow(ctx, `SELECT count(*) FROM slot WHERE g=$1`, g).Scan(&n); err != nil {
					return err
				}
				if n > 3 {
					violation("phantom: group %d holds %d rows of 3", g, n)
				}
				if n >= 3 {
					_, err := tx.Exec(ctx, `DELETE FROM slot WHERE id IN (SELECT id FROM slot WHERE g=$1 LIMIT 2)`, g)
					return err
				}
				_, err := tx.Exec(ctx, `INSERT INTO slot(id,g) VALUES ($1,$2)`, fmt.Sprintf("%d-%d", w, i), g)
				return err
			})
		}
	})
	// Atomicity: transactions that break the balances and add rows, then roll back,
	// or fail and COMMIT (which rolls back). Nobody may ever see them.
	spawn("rollback", 2*k, func(w int, c *client, st *stat) {
		for i := 0; live(); i++ {
			conn := c.get()
			if conn == nil {
				return
			}
			_, err := conn.Exec(ctx, "BEGIN")
			if err == nil {
				_, err = conn.Exec(ctx, `UPDATE acct SET bal = bal + 1000000 WHERE id=$1`, rand.Intn(accounts))
			}
			if err == nil {
				_, err = conn.Exec(ctx, `INSERT INTO log(id,w,seq,payload) VALUES ($1,-1,$2,'ghost')`, fmt.Sprintf("ghost-%d-%d", w, i), i)
			}
			end := "ROLLBACK"
			if err == nil {
				time.Sleep(time.Duration(rand.Intn(15)) * time.Millisecond)
				if i%2 == 0 {
					conn.Exec(ctx, `INSERT INTO acct(id,bal) VALUES (0,0)`) // fails: the key is there
					end = "COMMIT"
				}
			}
			tag, e2 := conn.Exec(ctx, end)
			if err == nil && e2 == nil && tag.String() != "ROLLBACK" {
				violation("a transaction that failed answered %s to %s", tag, end)
			}
			if e2 != nil {
				conn.Close(ctx)
			}
			count(st, e2)
		}
	})
	// Isolation: a transaction open for seconds, across commits and compactions, reads
	// the same from start to end (or fails, when its version is gone).
	spawn("longread", 2*k, func(w int, c *client, st *stat) {
		for live() {
			conn := c.get()
			if conn == nil {
				return
			}
			tx, err := conn.Begin(ctx)
			if err != nil {
				count(st, err)
				continue
			}
			read := func() (a [4]int64, err error) {
				err = tx.QueryRow(ctx, `SELECT sum(bal) FROM acct`).Scan(&a[0])
				if err == nil {
					err = tx.QueryRow(ctx, `SELECT count(*) FROM xfer`).Scan(&a[1])
				}
				if err == nil {
					err = tx.QueryRow(ctx, `SELECT count(*), max(n) FROM chain`).Scan(&a[2], &a[3])
				}
				return
			}
			a, err := read()
			if err == nil {
				time.Sleep(500*time.Millisecond + time.Duration(rand.Intn(2000))*time.Millisecond)
				var b [4]int64
				if b, err = read(); err == nil && a != b {
					violation("a long transaction read %v, then %v", a, b)
				}
			}
			tx.Rollback(ctx)
			count(st, err)
		}
	})
	// Isolation, lost updates: v = v + 1 with no BEGIN. No two acknowledged ones may
	// return the same v.
	spawn("incr", 3*k, func(w int, c *client, st *stat) {
		for live() {
			id := rand.Intn(4)
			for {
				conn := c.get()
				if conn == nil {
					return
				}
				var v int64
				err := conn.QueryRow(ctx, `UPDATE ctr SET v = v + 1 WHERE id=$1 RETURNING v`, id).Scan(&v)
				if cd := code(err); (cd == "40001" || cd == "55P03") && time.Now().Before(stop.Add(15*time.Second)) {
					st.mu.Lock()
					st.retry++
					st.mu.Unlock()
					time.Sleep(time.Duration(rand.Intn(10)) * time.Millisecond)
					continue
				}
				mu.Lock()
				if err != nil {
					ctrUnk[id]++
				} else {
					ctrAck[id]++
					if ctrSeen[[2]int64{int64(id), v}] {
						violation("lost update: counter %d returned %d to two increments", id, v)
					}
					ctrSeen[[2]int64{int64(id), v}] = true
				}
				mu.Unlock()
				st.mu.Lock()
				if err != nil {
					st.ambig++
				} else {
					st.ok++
				}
				st.mu.Unlock()
				if err != nil {
					st.err(err)
					time.Sleep(20 * time.Millisecond)
				}
				break
			}
		}
	})
	// Redis: optimistic increments with WATCH, MULTI and EXEC, across sidecars.
	spawn("watch", 4*k, func(w int, c *client, st *stat) {
		r := redis.NewClient(&redis.Options{Addr: c.s.redis(), MaxRetries: -1, PoolSize: 1, ReadTimeout: 60 * time.Second, Protocol: 2, DisableIdentity: true})
		defer r.Close()
		for live() {
			key := fmt.Sprintf("wc:%d", rand.Intn(2))
			var err error
			for {
				err = r.Watch(ctx, func(tx *redis.Tx) error {
					n, e := tx.Get(ctx, key).Int64()
					if e != nil && e != redis.Nil {
						return e
					}
					_, e = tx.TxPipelined(ctx, func(p redis.Pipeliner) error {
						p.Set(ctx, key, n+1, 0)
						return nil
					})
					return e
				}, key)
				again := err == redis.TxFailedErr || (err != nil && strings.HasPrefix(err.Error(), "TRYAGAIN"))
				if !again || time.Now().After(stop.Add(15*time.Second)) {
					break
				}
				st.mu.Lock()
				st.retry++
				st.mu.Unlock()
			}
			mu.Lock()
			if err == nil {
				watchAck[key]++
			} else {
				watchUnk[key]++
			}
			mu.Unlock()
			st.mu.Lock()
			if err == nil {
				st.ok++
			} else {
				st.ambig++
			}
			st.mu.Unlock()
			if err != nil {
				st.err(err)
				time.Sleep(50 * time.Millisecond)
			}
		}
	})
	// Schema changes under the writers: each conflicts with every concurrent commit.
	spawn("ddl", 1, func(w int, c *client, st *stat) {
		for i := 0; live(); i++ {
			time.Sleep(300 * time.Millisecond)
			q := `CREATE INDEX IF NOT EXISTS log_payload ON log(payload)`
			switch i % 4 {
			case 1:
				q = `DROP INDEX IF EXISTS log_payload`
			case 3:
				q = fmt.Sprintf(`ALTER TABLE batch ADD COLUMN extra%d int`, i)
			}
			c.tx(st, func(tx pgx.Tx) error {
				_, err := tx.Exec(ctx, q)
				if err != nil && strings.Contains(err.Error(), "duplicate column") {
					return nil // an earlier try of it landed
				}
				return err
			})
		}
	})
	spawn("reader", 4*k, func(w int, c *client, st *stat) {
		last := int64(0)
		for live() {
			conn := c.get()
			if conn == nil {
				return
			}
			t0 := time.Now()
			tx, err := conn.Begin(ctx)
			if err != nil {
				st.err(err)
				continue
			}
			var sum1, sum2 int64
			var n, cnt, mx int64
			err = tx.QueryRow(ctx, `SELECT sum(bal) FROM acct`).Scan(&sum1)
			if err == nil {
				err = tx.QueryRow(ctx, `SELECT count(*), max(n) FROM chain`).Scan(&cnt, &mx)
			}
			if err == nil {
				time.Sleep(time.Duration(rand.Intn(20)) * time.Millisecond)
				err = tx.QueryRow(ctx, `SELECT sum(bal) FROM acct`).Scan(&sum2)
			}
			if err == nil {
				err = tx.QueryRow(ctx, `SELECT max(n) FROM chain`).Scan(&n)
			}
			tx.Rollback(ctx)
			if err != nil {
				st.err(err)
				st.mu.Lock()
				st.failed++
				st.mu.Unlock()
				time.Sleep(10 * time.Millisecond)
				continue
			}
			if sum1 != accounts*initial || sum2 != sum1 {
				violation("snapshot: balances sum to %d then %d, want %d", sum1, sum2, accounts*initial)
			}
			if n != mx || cnt != mx+1 {
				violation("snapshot: chain max %d then %d, count %d", mx, n, cnt)
			}
			if mx < last && *crash == 0 {
				violation("a sidecar went back in time: chain %d after %d", mx, last)
			}
			last = mx
			st.mu.Lock()
			st.ok++
			st.lat = append(st.lat, time.Since(t0))
			st.mu.Unlock()
		}
	})
	spawn("redis", 8*k, func(w int, c *client, st *stat) {
		r := redis.NewClient(&redis.Options{Addr: c.s.redis(), MaxRetries: -1, PoolSize: 1, ReadTimeout: 60 * time.Second, Protocol: 2, DisableIdentity: true})
		defer r.Close()
		for i := 0; live(); i++ {
			key, val := fmt.Sprintf("k:%d:%d", w, i), fmt.Sprint(rand.Int63())
			t0 := time.Now()
			var err error
			inc := i%2 == 0
			for {
				if inc {
					err = r.Incr(ctx, "counter").Err()
				} else {
					err = r.Set(ctx, key, val, 0).Err()
				}
				if err == nil || !strings.HasPrefix(err.Error(), "TRYAGAIN") {
					break
				}
				st.mu.Lock()
				st.retry++
				st.mu.Unlock()
			}
			mu.Lock()
			switch {
			case err == nil && inc:
				incAck++
			case err == nil:
				setAck[key] = val
			case inc:
				incUnk++
			default:
				setUnk[key] = true
			}
			mu.Unlock()
			st.mu.Lock()
			if err == nil {
				st.ok++
				st.lat = append(st.lat, time.Since(t0))
			} else {
				st.ambig++
			}
			st.mu.Unlock()
			if err != nil {
				st.err(err)
				time.Sleep(50 * time.Millisecond)
			}
		}
	})
	kills := 0
	if *crash > 0 {
		for live() {
			time.Sleep(*crash)
			down := []*side{sides[rand.Intn(len(sides))]}
			if *crashall {
				down = sides
			}
			for _, s := range down {
				s.kill()
				kills++
			}
			for _, s := range down {
				s.start(ep)
			}
		}
	}
	wg.Wait()
	elapsed := *dur

	// ---- report
	fmt.Printf("== %s: %d sidecar(s), S3 latency +%v, compaction every %d segments, %d kill -9, %d lost responses, %d PUTs and %d GETs refused 503, %d requests in outages, %d proxy errors\n", *name, *nside, *latency, *compact, kills, dropped, refused, getRefused, downRefused, proxyErrs)
	var kinds []string
	for n := range stats {
		kinds = append(kinds, n)
	}
	sort.Strings(kinds)
	for _, n := range kinds {
		s := stats[n]
		if s.ambig > 0 && *drop == 0 && *err503 == 0 && *geterr == 0 && *outage == 0 && *crash == 0 && proxyErrs == 0 {
			violation("%s: %d commits unconfirmed though the bucket never failed", n, s.ambig)
		}
		sort.Slice(s.lat, func(i, j int) bool { return s.lat[i] < s.lat[j] })
		p := func(q float64) time.Duration {
			if len(s.lat) == 0 {
				return 0
			}
			return s.lat[int(q*float64(len(s.lat)-1))].Round(time.Millisecond / 10)
		}
		fmt.Printf("  %-9s ok %6d (%.0f/s)  40001/TRYAGAIN %5d  55P03 %5d  unknown %d  failed %d  p50 %v p99 %v max %v\n", n, s.ok, float64(s.ok)/elapsed.Seconds(), s.retry, s.locked, s.ambig, s.failed, p(.5), p(.99), p(1))
		for e, c := range s.errs {
			fmt.Printf("      %5d x %s\n", c, e)
		}
	}
	fmt.Printf("  S3 through the proxy: %d requests over %d new connections\n", reqs, newConns)
	fmt.Printf("  read-your-writes checked %d times\n", ryw)
	if ghosts > 0 {
		fmt.Printf("  %d transactions answered 40001/error had in fact committed\n", ghosts)
	}

	// ---- verify through a new sidecar straight on MinIO
	for _, s := range sides {
		s.kill()
	}
	fresh := &side{i: *nside}
	fresh.start(*minio)
	defer fresh.kill()
	conn, err := pgx.Connect(ctx, fresh.pg())
	if err != nil {
		violation("a fresh sidecar does not open: %v", err)
	} else {
		verifyIDs := func(table, col string, ack, unk map[string]bool) {
			rows, err := conn.Query(ctx, `SELECT `+col+` FROM `+table)
			if err != nil {
				violation("%s unreadable: %v", table, err)
				return
			}
			got := map[string]int{}
			for rows.Next() {
				var id string
				rows.Scan(&id)
				got[id]++
			}
			if rows.Err() != nil {
				violation("%s unreadable: %v", table, rows.Err())
				return
			}
			lost, ghost := 0, 0
			for id := range ack {
				if got[id] == 0 {
					lost++
				}
			}
			for id, n := range got {
				if n > 1 {
					violation("%s: %s is there %d times", table, id, n)
				}
				if !ack[id] && !unk[id] && id != "genesis" {
					ghost++
				}
			}
			if lost > 0 {
				violation("%s: %d of %d acknowledged commits LOST", table, lost, len(ack))
			}
			if ghost > 0 {
				violation("%s: %d rows nobody wrote", table, ghost)
			}
			fmt.Printf("  check %-6s rows %d, acked %d, unknown %d, lost %d\n", table, len(got), len(ack), len(unk), lost)
		}
		verifyIDs("log", "id", logAck, logUnk)
		verifyIDs("xfer", "id", xAck, xUnk)
		ca, cu := map[string]bool{}, chUnk
		for w := range chAck {
			ca[w] = true
		}
		verifyIDs("chain", "who", ca, cu)
		// balances from the ledger
		want := map[int]int64{}
		for i := 0; i < accounts; i++ {
			want[i] = initial
		}
		rows, err := conn.Query(ctx, `SELECT a,b,amt FROM xfer`)
		if err == nil {
			for rows.Next() {
				var a, b int
				var m int64
				rows.Scan(&a, &b, &m)
				want[a] -= m
				want[b] += m
			}
			if rows.Err() == nil {
				off := 0
				rows, err = conn.Query(ctx, `SELECT id,bal FROM acct`)
				if err != nil {
					violation("acct unreadable: %v", err)
				} else {
					n := 0
					for rows.Next() {
						var id int
						var b int64
						rows.Scan(&id, &b)
						n++
						if want[id] != b {
							off++
						}
					}
					if rows.Err() != nil || n != accounts {
						violation("acct: %d rows, %v", n, rows.Err())
					}
					if off > 0 {
						violation("lost update: %d balances differ from their ledger", off)
					}
					fmt.Printf("  check acct   %d balances equal the replay of the ledger\n", n-off)
				}
			}
		}
		// chain: gapless, hashes link, real-time order
		rows, err = conn.Query(ctx, `SELECT n,who,hash FROM chain ORDER BY n`)
		if err == nil {
			prev, i := "", 0
			for rows.Next() {
				var n int
				var who, hash string
				rows.Scan(&n, &who, &hash)
				if n != i {
					violation("chain: %d where %d belongs", n, i)
					break
				}
				if i > 0 && hash != h(prev, who) {
					violation("chain: broken link at %d", n)
					break
				}
				if r, ok := chAck[who]; ok && r.n != n {
					violation("chain: %s was told %d, is %d", who, r.n, n)
				}
				prev = hash
				i++
			}
			var rs []rec
			for _, r := range chAck {
				rs = append(rs, r)
			}
			sort.Slice(rs, func(i, j int) bool { return rs[i].n < rs[j].n })
			inv := 0
			var maxStart time.Time
			for _, r := range rs { // one with a smaller n must not have started after a larger n was acked
				if r.end.Before(maxStart) {
					inv++
				}
				if r.start.After(maxStart) {
					maxStart = r.start
				}
			}
			if inv > 0 {
				violation("order: %d commits out of real-time order", inv)
			}
			fmt.Printf("  check chain  %d links, gapless and in real-time order: %v\n", i, inv == 0)
		}
		if stats["batch"] != nil {
			got := map[string]int64{}
			rows, err := conn.Query(ctx, `SELECT b, count(*) FROM batch GROUP BY b`)
			if err == nil {
				for rows.Next() {
					var b string
					var n int64
					rows.Scan(&b, &n)
					got[b] = n
				}
				err = rows.Err()
			}
			if err != nil {
				violation("batch unreadable: %v", err)
			}
			lost, kept, part := 0, 0, 0
			for b, n := range got {
				if batches[b] == nil {
					violation("batch: %d rows of %q, which nobody committed", n, b)
				}
			}
			for b, s := range batches {
				switch g := got[b]; {
				case g != 0 && g != s.n:
					part++
					violation("batch %s: %d of its %d rows: a transaction applied in part", b, g, s.n)
				case s.put == acked && !s.deleted && g == 0:
					lost++
				case s.put == acked && s.deleted && s.del == acked && g != 0:
					kept++
				}
			}
			if lost > 0 || kept > 0 {
				violation("batch: %d acknowledged batches lost, %d acknowledged deletes undone", lost, kept)
			}
			fmt.Printf("  check batch  %d batches, %d left, in part %d, lost %d, deletes undone %d\n", len(batches), len(got), part, lost, kept)
		}
		if stats["fk"] != nil {
			var orphans, children int64
			err := conn.QueryRow(ctx, `SELECT count(*) FROM child WHERE parent_id NOT IN (SELECT id FROM parent)`).Scan(&orphans)
			if err == nil {
				err = conn.QueryRow(ctx, `SELECT count(*) FROM child`).Scan(&children)
			}
			if err != nil || orphans > 0 {
				violation("foreign key: %d children without a parent (%v)", orphans, err)
			}
			fmt.Printf("  check fk     %d children, without a parent %d\n", children, orphans)
		}
		if stats["phantom"] != nil {
			over, groups := 0, 0
			rows, err := conn.Query(ctx, `SELECT g, count(*) FROM slot GROUP BY g`)
			if err == nil {
				for rows.Next() {
					var g, n int64
					rows.Scan(&g, &n)
					groups++
					if n > 3 {
						over++
					}
				}
				err = rows.Err()
			}
			if err != nil || over > 0 {
				violation("phantom: %d groups over their limit (%v)", over, err)
			}
			fmt.Printf("  check slot   %d groups, over the limit %d\n", groups, over)
		}
		if stats["incr"] != nil {
			rows, err := conn.Query(ctx, `SELECT id, v FROM ctr`)
			var acks, unks int64
			if err == nil {
				for rows.Next() {
					var id int
					var v int64
					rows.Scan(&id, &v)
					acks, unks = acks+ctrAck[id], unks+ctrUnk[id]
					if v < ctrAck[id] || v > ctrAck[id]+ctrUnk[id] {
						violation("counter %d is %d, want %d..%d", id, v, ctrAck[id], ctrAck[id]+ctrUnk[id])
					}
				}
				err = rows.Err()
			}
			if err != nil {
				violation("ctr unreadable: %v", err)
			}
			fmt.Printf("  check ctr    %d increments acked, %d unknown, every counter within them\n", acks, unks)
		}
		if stats["watch"] != nil {
			r := redis.NewClient(&redis.Options{Addr: fresh.redis(), Protocol: 2, DisableIdentity: true})
			for _, key := range []string{"wc:0", "wc:1"} {
				v, err := r.Get(ctx, key).Int64()
				if err == redis.Nil {
					v, err = 0, nil
				}
				if err != nil || v < watchAck[key] || v > watchAck[key]+watchUnk[key] {
					violation("redis %s is %d, want %d..%d (%v)", key, v, watchAck[key], watchAck[key]+watchUnk[key], err)
				}
				fmt.Printf("  check watch  %s = %d (acked %d, unknown %d)\n", key, v, watchAck[key], watchUnk[key])
			}
			r.Close()
		}
		if stats["redis"] != nil {
			r := redis.NewClient(&redis.Options{Addr: fresh.redis(), Protocol: 2, DisableIdentity: true})
			v, err := r.Get(ctx, "counter").Int64()
			if err != nil {
				violation("redis counter: %v", err)
			} else if v < incAck || v > incAck+incUnk {
				violation("redis counter is %d, want %d..%d", v, incAck, incAck+incUnk)
			}
			lost := 0
			for k, val := range setAck {
				if g, err := r.Get(ctx, k).Result(); err != nil || g != val {
					lost++
				}
			}
			if lost > 0 {
				violation("redis: %d of %d acknowledged SETs lost or wrong", lost, len(setAck))
			}
			fmt.Printf("  check redis  counter %d (acked %d, unknown %d), %d SETs, lost %d\n", v, incAck, incUnk, len(setAck), lost)
		}
		conn.Close(ctx)
	}
	// ---- the file itself
	out := filepath.Join(*dir, *name+".sqlite")
	os.Remove(out)
	c := exec.Command(*bin, "export", "s3://stress/"+*name, out)
	c.Env = env(*minio)
	if b, err := c.CombinedOutput(); err != nil {
		violation("export: %v %s", err, b)
	} else {
		b, err := exec.Command("sqlite3", out, "PRAGMA integrity_check; PRAGMA foreign_key_check;").CombinedOutput()
		s := strings.TrimSpace(string(b))
		if s != "ok" {
			violation("integrity_check: %v %.300s", err, s)
		} else {
			fmt.Println("  check file   PRAGMA integrity_check: ok")
		}
	}
	fmt.Printf("== %s: %d violation(s)\n", *name, bad)
	if bad > 0 {
		return 1
	}
	return 0
}

var newConns, reqs, ryw int64
