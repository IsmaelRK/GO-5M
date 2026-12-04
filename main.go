package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/csv"
	"errors"
	"fmt"
	"hash/maphash"
	"io"
	"log"
	"os"
	"runtime/debug"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	defaultDSN = "postgres://dgo:dgo@postgres:5432/dgo?sslmode=disable"

	copySQL = "COPY person (nome, data_nascimento, profissao, email) FROM STDIN (FORMAT binary)"

	// folga no buffer para a última linha não forçar realocação
	bufferSlack = 64 * 1024
)

// csvPath pode ser trocado por CSV_PATH (ex.: CSV_PATH=/tmp/data.csv, copiado para
// dentro do container para evitar o bind mount lento do Windows).
var csvPath = envStr("CSV_PATH", "data.csv")

// Variáveis de ambiente opcionais:
//
//	CSV_PATH       (padrão data.csv) caminho do CSV
//	DEDUP          (padrão true)  dedup de e-mails em memória; false se o CSV já é único
//
//	DATABASE_URL   DSN do Postgres
//	UNLOGGED       (padrão true)  carrega com a tabela UNLOGGED (sem WAL)
//	PK_INDEX       (padrão true)  recria a PRIMARY KEY(id) ao final
//	UNIQUE_INDEX   (padrão true)  recria o UNIQUE(email) ao final
//	SEQ_CACHE      (padrão 0)     se >0, ajusta CACHE da sequence do id (gera lacunas nos ids)
//	LOGGED_AFTER   (padrão false) volta a tabela para LOGGED ao final (reescreve a tabela)
//	MAINT_WORKERS  (padrão 4)     max_parallel_maintenance_workers para o índice

type BenchmarkConfig struct {
	Workers       int
	BufferBytes   int // tamanho de cada buffer binário enviado ao COPY
	QueueDepth    int // buffers na fila entre parse e envio, por worker
	DBConnections int
	Dedup         bool // preenchido a partir da env DEDUP
}

type BenchmarkResult struct {
	Config           BenchmarkConfig
	RecordsProcessed int64
	Inserted         int64
	Ignored          int64
	Duration         time.Duration
	RecordsPerSecond float64
}

type workerMetrics struct {
	Records      int64
	Inserted     int64 // confirmado pelo servidor (command tag do COPY)
	Dups         int64
	InvalidDates int64
	Buffers      int64
	Bytes        int64

	FileSeek     time.Duration
	PoolAcquire  time.Duration
	ProducerWait time.Duration // produtor bloqueado esperando o COPY -> gargalo no banco
	ConsumerWait time.Duration // COPY esperando dados -> gargalo na CPU/parse
	CopyTotal    time.Duration
	WorkerTotal  time.Duration
}

func main() {
	// Com dedup por hash e buffers reaproveitados quase não sobra lixo.
	debug.SetGCPercent(400)

	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		dsn = defaultDSN
	}

	configs := generateConfigs()
	results := make([]BenchmarkResult, 0, len(configs))

	fmt.Printf("Total de configurações: %d\n\n", len(configs))

	for i, config := range configs {
		fmt.Printf(
			"[%d/%d] Workers=%d Buffer=%dKB Queue=%d DBConnections=%d\n",
			i+1, len(configs),
			config.Workers, config.BufferBytes/1024, config.QueueDepth, config.DBConnections,
		)

		result, err := runBenchmark(dsn, config)
		if err != nil {
			log.Fatalf("Erro no benchmark: %v", err)
		}
		results = append(results, result)

		fmt.Printf(
			"\nRESULTADO: Processados=%d Inseridos=%d Ignorados=%d Tempo=%s Registros/s=%.2f\n\n",
			result.RecordsProcessed, result.Inserted, result.Ignored,
			result.Duration.Round(time.Millisecond), result.RecordsPerSecond,
		)
	}

	rankResults(results)
	printRanking(results)
}

// ----------------------------------------------------
// DEDUP SHARDED POR HASH DE 64 BITS (sem ponteiros -> GC não varre)
// ----------------------------------------------------
//
// ATENÇÃO: usa só o hash de 64 bits do e-mail. A chance de colisão é ínfima
// (~n²/2^65; para 50M de linhas, na ordem de 1e-4), mas existe. Se não puder
// aceitar isso, trocar a chave por [2]uint64 (hash de 128 bits).

type dedupShard struct {
	mu sync.Mutex
	m  map[uint64]struct{}
	_  [40]byte // padding para evitar false sharing entre shards
}

type shardedDedup struct {
	seed   maphash.Seed
	shards [256]dedupShard
}

func newShardedDedup(estimatedPerShard int) *shardedDedup {
	d := &shardedDedup{seed: maphash.MakeSeed()}
	for i := range d.shards {
		d.shards[i].m = make(map[uint64]struct{}, estimatedPerShard)
	}
	return d
}

// add devolve true se o e-mail é inédito (e o registra).
func (d *shardedDedup) add(email []byte) bool {
	h := maphash.Bytes(d.seed, email)
	s := &d.shards[h>>56]
	s.mu.Lock()
	_, exists := s.m[h]
	if !exists {
		s.m[h] = struct{}{}
	}
	s.mu.Unlock()
	return !exists
}

// ----------------------------------------------------
// COPY BINÁRIO
// ----------------------------------------------------

// Assinatura "PGCOPY\n\377\r\n\0" + flags (int32=0) + tamanho da extensão (int32=0)
var pgCopyHeader = func() []byte {
	h := []byte("PGCOPY\n\xff\r\n\x00")
	h = append(h, 0, 0, 0, 0) // flags
	h = append(h, 0, 0, 0, 0) // extensão do header
	return h
}()

func appendRow(b []byte, nome, prof, email []byte, days int32) []byte {
	b = binary.BigEndian.AppendUint16(b, 4) // número de colunas
	b = binary.BigEndian.AppendUint32(b, uint32(len(nome)))
	b = append(b, nome...)
	b = binary.BigEndian.AppendUint32(b, 4) // date = int32 (dias desde 2000-01-01)
	b = binary.BigEndian.AppendUint32(b, uint32(days))
	b = binary.BigEndian.AppendUint32(b, uint32(len(prof)))
	b = append(b, prof...)
	b = binary.BigEndian.AppendUint32(b, uint32(len(email)))
	b = append(b, email...)
	return b
}

// chanReader transforma o canal de buffers num io.Reader para o PgConn.CopyFrom
// e devolve os buffers consumidos ao pool livre.
type chanReader struct {
	ctx  context.Context
	ch   <-chan []byte
	free chan<- []byte
	cur  []byte
	orig []byte

	wait time.Duration // tempo esperando dados do produtor
}

func (r *chanReader) Read(p []byte) (int, error) {
	for len(r.cur) == 0 {
		if r.orig != nil {
			select {
			case r.free <- r.orig[:0]:
			default:
			}
			r.orig = nil
		}
		t := time.Now()
		select {
		case b, ok := <-r.ch:
			r.wait += time.Since(t)
			if !ok {
				return 0, io.EOF
			}
			r.orig, r.cur = b, b
		case <-r.ctx.Done():
			return 0, r.ctx.Err()
		}
	}
	n := copy(p, r.cur)
	r.cur = r.cur[n:]
	return n, nil
}

// ----------------------------------------------------
// BENCHMARK
// ----------------------------------------------------

func runBenchmark(dsn string, config BenchmarkConfig) (BenchmarkResult, error) {
	result := BenchmarkResult{Config: config}

	if config.Workers <= 0 || config.BufferBytes <= 0 || config.QueueDepth <= 0 ||
		config.DBConnections < config.Workers {
		return result, fmt.Errorf("configuração inválida")
	}

	config.Dedup = envBool("DEDUP", true)
	unlogged := envBool("UNLOGGED", true)
	pkIdx := envBool("PK_INDEX", true)
	uniqueIdx := envBool("UNIQUE_INDEX", true)
	seqCache := envInt("SEQ_CACHE", 0)
	loggedAfter := envBool("LOGGED_AFTER", false)
	maintWorkers := envInt("MAINT_WORKERS", 4)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	fmt.Println("\n========== INICIALIZAÇÃO ==========")

	t0 := time.Now()
	poolConfig, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return result, err
	}
	poolConfig.MaxConns = int32(config.DBConnections)
	poolConfig.MinConns = int32(config.Workers)
	poolConfig.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, "SET synchronous_commit = off")
		return err
	}
	fmt.Printf("[INIT] ParseConfig: %s\n", time.Since(t0))

	t0 = time.Now()
	pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
	if err != nil {
		return result, err
	}
	defer pool.Close()
	fmt.Printf("[INIT] Pool creation: %s\n", time.Since(t0))

	t0 = time.Now()
	if err := pool.Ping(ctx); err != nil {
		return result, err
	}
	fmt.Printf("[INIT] PostgreSQL Ping: %s\n", time.Since(t0))

	t0 = time.Now()
	if _, err := pool.Exec(ctx, "TRUNCATE TABLE person RESTART IDENTITY"); err != nil {
		return result, fmt.Errorf("erro ao limpar tabela: %w", err)
	}
	fmt.Printf("[INIT] TRUNCATE: %s\n", time.Since(t0))

	t0 = time.Now()
	if _, err := pool.Exec(ctx, "ALTER TABLE person DROP CONSTRAINT IF EXISTS person_email_key"); err != nil {
		return result, fmt.Errorf("erro ao remover constraint: %w", err)
	}
	fmt.Printf("[INIT] DROP CONSTRAINT (email): %s\n", time.Since(t0))

	// A PK em id seria mantida linha a linha durante a carga: remove e recria no final.
	t0 = time.Now()
	if _, err := pool.Exec(ctx, "ALTER TABLE person DROP CONSTRAINT IF EXISTS person_pkey"); err != nil {
		return result, fmt.Errorf("erro ao remover PK: %w", err)
	}
	fmt.Printf("[INIT] DROP CONSTRAINT (pkey): %s\n", time.Since(t0))

	if seqCache > 0 {
		var seqName *string
		if err := pool.QueryRow(ctx, "SELECT pg_get_serial_sequence('person','id')").Scan(&seqName); err != nil {
			return result, err
		}
		if seqName != nil {
			if _, err := pool.Exec(ctx, fmt.Sprintf("ALTER SEQUENCE %s CACHE %d", *seqName, seqCache)); err != nil {
				return result, fmt.Errorf("erro ao ajustar CACHE da sequence: %w", err)
			}
		}
	}

	// Tabela vazia: o ALTER é praticamente instantâneo.
	t0 = time.Now()
	mode := "UNLOGGED"
	if !unlogged {
		mode = "LOGGED"
	}
	if _, err := pool.Exec(ctx, "ALTER TABLE person SET "+mode); err != nil {
		return result, fmt.Errorf("erro ao ajustar %s: %w", mode, err)
	}
	fmt.Printf("[INIT] SET %s: %s\n", mode, time.Since(t0))

	t0 = time.Now()
	info, err := os.Stat(csvPath)
	if err != nil {
		return result, err
	}
	fileSize := info.Size()
	headerEnd, err := findHeaderEnd(csvPath)
	if err != nil {
		return result, err
	}
	dataSize := fileSize - headerEnd
	fmt.Printf("[FILE] File size: %.2f MB\n", float64(fileSize)/(1024*1024))
	fmt.Printf("[FILE] Header size: %d bytes\n", headerEnd)
	fmt.Printf("[FILE] Data size: %.2f MB\n", float64(dataSize)/(1024*1024))
	fmt.Printf("[FILE] Metadata/read header: %s\n", time.Since(t0))

	if dataSize <= 0 {
		return result, nil
	}

	// Estimativa ~75 bytes por linha / 256 shards para evitar rehash dos maps.
	estRows := int(dataSize / 75)
	perShard := estRows/256 + 64
	if !config.Dedup {
		perShard = 0
	}
	dedup := newShardedDedup(perShard)

	var processed, inserted, ignored atomic.Int64
	workerErrors := make(chan error, config.Workers)
	metrics := make([]workerMetrics, config.Workers)

	var wg sync.WaitGroup
	wg.Add(config.Workers)

	start := time.Now()

	for i := 0; i < config.Workers; i++ {
		chunkStart := headerEnd + (dataSize*int64(i))/int64(config.Workers)
		chunkEnd := headerEnd + (dataSize*int64(i+1))/int64(config.Workers)

		go func(id int, cStart, cEnd int64) {
			defer wg.Done()

			m, err := copyChunkWorker(ctx, pool, dedup, config, headerEnd, cStart, cEnd)
			metrics[id] = m
			processed.Add(m.Records)
			inserted.Add(m.Inserted)
			ignored.Add(m.Dups + m.InvalidDates)

			if err != nil && !errors.Is(err, context.Canceled) {
				workerErrors <- err
				cancel()
			}
		}(i, chunkStart, chunkEnd)
	}

	wg.Wait()
	workersDuration := time.Since(start)
	close(workerErrors)

	for err := range workerErrors {
		if err != nil {
			return result, err
		}
	}

	// Recria PK e UNIQUE ao final (opcionais), cada um cronometrado separadamente.
	var pkDuration, indexDuration time.Duration
	if pkIdx || uniqueIdx {
		idxConn, err := pool.Acquire(ctx)
		if err != nil {
			return result, err
		}
		for _, s := range []string{
			"SET maintenance_work_mem = '2GB'",
			fmt.Sprintf("SET max_parallel_maintenance_workers = %d", maintWorkers),
		} {
			if _, err := idxConn.Exec(ctx, s); err != nil {
				idxConn.Release()
				return result, fmt.Errorf("erro em %q: %w", s, err)
			}
		}
		if pkIdx {
			t := time.Now()
			if _, err := idxConn.Exec(ctx, "ALTER TABLE person ADD CONSTRAINT person_pkey PRIMARY KEY (id)"); err != nil {
				idxConn.Release()
				return result, fmt.Errorf("erro ao recriar PK: %w", err)
			}
			pkDuration = time.Since(t)
		}
		if uniqueIdx {
			t := time.Now()
			if _, err := idxConn.Exec(ctx, "ALTER TABLE person ADD CONSTRAINT person_email_key UNIQUE (email)"); err != nil {
				idxConn.Release()
				return result, fmt.Errorf("erro ao recriar UNIQUE: %w", err)
			}
			indexDuration = time.Since(t)
		}
		idxConn.Release()
	}

	var loggedDuration time.Duration
	if unlogged && loggedAfter {
		lStart := time.Now()
		if _, err := pool.Exec(ctx, "ALTER TABLE person SET LOGGED"); err != nil {
			return result, fmt.Errorf("erro ao voltar para LOGGED: %w", err)
		}
		loggedDuration = time.Since(lStart)
	}

	totalDuration := time.Since(start)

	fmt.Println("\n========== MÉTRICAS POR WORKER ==========")
	fmt.Println("ProducerWait alto => gargalo no Postgres | ConsumerWait alto => gargalo na CPU (parse/dedup)")
	for i, m := range metrics {
		var mbps float64
		if m.CopyTotal > 0 {
			mbps = float64(m.Bytes) / (1024 * 1024) / m.CopyTotal.Seconds()
		}
		fmt.Printf("\n--- WORKER %d ---\n", i)
		fmt.Printf("Records:        %d\n", m.Records)
		fmt.Printf("Inserted:       %d\n", m.Inserted)
		fmt.Printf("Dups:           %d\n", m.Dups)
		fmt.Printf("Invalid dates:  %d\n", m.InvalidDates)
		fmt.Printf("Buffers:        %d (%.1f MB, %.1f MB/s)\n", m.Buffers, float64(m.Bytes)/(1024*1024), mbps)
		fmt.Printf("File seek:      %s\n", m.FileSeek)
		fmt.Printf("Pool acquire:   %s\n", m.PoolAcquire)
		fmt.Printf("ProducerWait:   %s\n", m.ProducerWait)
		fmt.Printf("ConsumerWait:   %s\n", m.ConsumerWait)
		fmt.Printf("COPY total:     %s\n", m.CopyTotal)
		fmt.Printf("Worker total:   %s\n", m.WorkerTotal)
	}

	fmt.Println("\n========== TEMPO TOTAL ==========")
	fmt.Printf("Workers (COPY):     %s\n", workersDuration)
	if pkIdx {
		fmt.Printf("PK index build:     %s\n", pkDuration)
	}
	if uniqueIdx {
		fmt.Printf("UNIQUE index build: %s\n", indexDuration)
	}
	if loggedDuration > 0 {
		fmt.Printf("SET LOGGED:         %s\n", loggedDuration)
	}
	fmt.Printf("Total end-to-end:   %s\n", totalDuration)

	result.RecordsProcessed = processed.Load()
	result.Inserted = inserted.Load()
	result.Ignored = ignored.Load()
	result.Duration = totalDuration
	if totalDuration > 0 {
		result.RecordsPerSecond = float64(result.RecordsProcessed) / totalDuration.Seconds()
	}

	return result, nil
}

// ----------------------------------------------------
// WORKER (produtor: lê/parseia/dedup  |  consumidor: um COPY binário longo)
// ----------------------------------------------------

func copyChunkWorker(
	ctx context.Context,
	pool *pgxpool.Pool,
	dedup *shardedDedup,
	cfg BenchmarkConfig,
	headerEnd, chunkStart, chunkEnd int64,
) (m workerMetrics, retErr error) {
	wStart := time.Now()
	defer func() { m.WorkerTotal = time.Since(wStart) }()

	f, err := os.Open(csvPath)
	if err != nil {
		return m, err
	}
	defer f.Close()

	// Posicionamento: cada worker começa na primeira linha completa a partir de chunkStart.
	t0 := time.Now()
	var pos int64
	var br *bufio.Reader
	if chunkStart <= headerEnd {
		if _, err := f.Seek(headerEnd, io.SeekStart); err != nil {
			return m, err
		}
		br = bufio.NewReaderSize(f, 1<<20)
		pos = headerEnd
	} else {
		if _, err := f.Seek(chunkStart-1, io.SeekStart); err != nil {
			return m, err
		}
		br = bufio.NewReaderSize(f, 1<<20)
		discard, err := br.ReadBytes('\n')
		if err != nil {
			m.FileSeek = time.Since(t0)
			if errors.Is(err, io.EOF) {
				return m, nil
			}
			return m, err
		}
		pos = (chunkStart - 1) + int64(len(discard))
	}
	m.FileSeek = time.Since(t0)

	if pos >= chunkEnd {
		return m, nil
	}

	t0 = time.Now()
	conn, err := pool.Acquire(ctx)
	m.PoolAcquire = time.Since(t0)
	if err != nil {
		return m, err
	}
	defer conn.Release()

	// ---- pipeline ----
	wctx, wcancel := context.WithCancel(ctx)
	defer wcancel()

	nbuf := cfg.QueueDepth + 2 // 1 no produtor + fila + 1 no leitor
	free := make(chan []byte, nbuf)
	for i := 0; i < nbuf; i++ {
		free <- make([]byte, 0, cfg.BufferBytes+bufferSlack)
	}
	ch := make(chan []byte, cfg.QueueDepth)
	reader := &chanReader{ctx: wctx, ch: ch, free: free}
	errc := make(chan error, 1)

	go func() {
		t := time.Now()
		tag, err := conn.Conn().PgConn().CopyFrom(wctx, reader, copySQL)
		m.CopyTotal = time.Since(t) // lido pelo produtor só após <-errc
		if err != nil {
			wcancel()
			errc <- fmt.Errorf("erro no COPY: %w", err)
			return
		}
		m.Inserted = tag.RowsAffected()
		errc <- nil
	}()

	// abort encerra o COPY e escolhe o erro mais relevante para devolver.
	abort := func(perr error) error {
		wcancel()
		cerr := <-errc
		m.ConsumerWait = reader.wait
		if perr != nil && !errors.Is(perr, context.Canceled) {
			return perr
		}
		if cerr != nil {
			return cerr
		}
		return perr
	}

	// fail encerra o pipeline e só então copia m (que o consumidor termina de preencher).
	fail := func(perr error) (workerMetrics, error) {
		e := abort(perr)
		return m, e
	}

	var buf []byte
	getBuf := func() error {
		t := time.Now()
		select {
		case b := <-free:
			buf = b[:0]
			m.ProducerWait += time.Since(t)
			return nil
		case <-wctx.Done():
			return wctx.Err()
		}
	}
	sendBuf := func() error {
		t := time.Now()
		select {
		case ch <- buf:
			m.ProducerWait += time.Since(t)
			m.Buffers++
			m.Bytes += int64(len(buf))
			return nil
		case <-wctx.Done():
			return wctx.Err()
		}
	}

	if err := getBuf(); err != nil {
		return fail(err)
	}
	buf = append(buf, pgCopyHeader...)

	for pos < chunkEnd {
		if err := wctx.Err(); err != nil {
			return fail(err)
		}

		line, rerr := readLineFast(br)
		if len(line) > 0 {
			pos += int64(len(line))
			trimmed := trimEOL(line)
			if len(trimmed) > 0 {
				m.Records++

				nome, nasc, prof, email, perr := parseCSVLine(trimmed)
				if perr != nil {
					return fail(perr)
				}

				days, ok := parseDateDays(nasc)
				switch {
				case !ok:
					m.InvalidDates++
				case cfg.Dedup && !dedup.add(email):
					m.Dups++
				default:
					buf = appendRow(buf, nome, prof, email, days)
					if len(buf) >= cfg.BufferBytes {
						if err := sendBuf(); err != nil {
							return fail(err)
						}
						if err := getBuf(); err != nil {
							return fail(err)
						}
					}
				}
			}
		}

		if rerr != nil {
			if errors.Is(rerr, io.EOF) {
				break
			}
			return fail(rerr)
		}
	}

	// trailer do formato binário + último buffer
	buf = binary.BigEndian.AppendUint16(buf, 0xFFFF)
	if err := sendBuf(); err != nil {
		return fail(err)
	}
	close(ch)

	cerr := <-errc
	m.ConsumerWait = reader.wait
	if cerr != nil {
		return m, cerr
	}
	return m, nil
}

// ----------------------------------------------------
// CSV / DATE HELPERS
// ----------------------------------------------------

func findHeaderEnd(path string) (int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()

	br := bufio.NewReaderSize(f, 64*1024)
	line, err := br.ReadBytes('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return 0, err
	}
	return int64(len(line)), nil
}

// readLineFast devolve uma fatia do buffer interno (válida até a próxima leitura).
// Como appendRow copia os bytes imediatamente, isso é seguro.
func readLineFast(br *bufio.Reader) ([]byte, error) {
	line, err := br.ReadSlice('\n')
	if !errors.Is(err, bufio.ErrBufferFull) {
		return line, err
	}
	full := append([]byte(nil), line...)
	rest, err := br.ReadBytes('\n')
	full = append(full, rest...)
	return full, err
}

func trimEOL(b []byte) []byte {
	n := len(b)
	if n > 0 && b[n-1] == '\n' {
		n--
	}
	if n > 0 && b[n-1] == '\r' {
		n--
	}
	return b[:n]
}

// parseCSVLine faz um único scan da linha e devolve subfatias dela (sem alocar)
// no caminho rápido. Se aparecer aspas, cai no encoding/csv.
func parseCSVLine(line []byte) (nome, nasc, prof, email []byte, err error) {
	var idx [3]int
	n, extra := 0, 0
	for i, c := range line {
		switch c {
		case '"':
			return parseQuotedLine(line)
		case ',':
			if n < 3 {
				idx[n] = i
				n++
			} else {
				extra++
			}
		}
	}
	if n < 3 {
		return nil, nil, nil, nil, errors.New("linha inválida: menos de 4 colunas")
	}
	if extra > 0 {
		return nil, nil, nil, nil, errors.New("linha inválida: mais de 4 colunas")
	}
	return line[:idx[0]], line[idx[0]+1 : idx[1]], line[idx[1]+1 : idx[2]], line[idx[2]+1:], nil
}

func parseQuotedLine(line []byte) (nome, nasc, prof, email []byte, err error) {
	r := csv.NewReader(bytes.NewReader(line))
	cols, err := r.Read()
	if err != nil {
		return nil, nil, nil, nil, err
	}
	if len(cols) != 4 {
		return nil, nil, nil, nil, fmt.Errorf("esperado 4 colunas, obtido %d", len(cols))
	}
	return []byte(cols[0]), []byte(cols[1]), []byte(cols[2]), []byte(cols[3]), nil
}

// parseDateDays converte "DD/MM/YYYY" em dias desde 2000-01-01 (epoch do Postgres).
func parseDateDays(s []byte) (int32, bool) {
	if len(s) != 10 || s[2] != '/' || s[5] != '/' {
		return 0, false
	}
	d1, d2 := s[0]-'0', s[1]-'0'
	m1, m2 := s[3]-'0', s[4]-'0'
	y1, y2, y3, y4 := s[6]-'0', s[7]-'0', s[8]-'0', s[9]-'0'
	if d1 > 9 || d2 > 9 || m1 > 9 || m2 > 9 || y1 > 9 || y2 > 9 || y3 > 9 || y4 > 9 {
		return 0, false
	}

	day := int(d1)*10 + int(d2)
	month := int(m1)*10 + int(m2)
	year := int(y1)*1000 + int(y2)*100 + int(y3)*10 + int(y4)

	if year < 1 || month < 1 || month > 12 || day < 1 {
		return 0, false
	}

	var maxDays int
	switch month {
	case 2:
		if (year%4 == 0 && year%100 != 0) || (year%400 == 0) {
			maxDays = 29
		} else {
			maxDays = 28
		}
	case 4, 6, 9, 11:
		maxDays = 30
	default:
		maxDays = 31
	}
	if day > maxDays {
		return 0, false
	}

	return daysFromCivil(year, month, day), true
}

// daysFromCivil: algoritmo de Howard Hinnant, ajustado para a época 2000-01-01.
// Válido para ano >= 1.
func daysFromCivil(y, m, d int) int32 {
	if m <= 2 {
		y--
	}
	era := y / 400
	yoe := y - era*400
	doy := (153*((m+9)%12)+2)/5 + d - 1
	doe := yoe*365 + yoe/4 - yoe/100 + doy
	return int32(era*146097 + doe - 719468 - 10957)
}

// ----------------------------------------------------
// ENV HELPERS
// ----------------------------------------------------

func envStr(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

func envBool(name string, def bool) bool {
	v := os.Getenv(name)
	if v == "" {
		return def
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return def
	}
	return b
}

func envInt(name string, def int) int {
	v := os.Getenv(name)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return def
	}
	return n
}

// ----------------------------------------------------
// CONFIGS & RANKING
// ----------------------------------------------------

func generateConfigs() []BenchmarkConfig {
	const kb = 1 << 10
	return []BenchmarkConfig{
		{Workers: 24, BufferBytes: 2048 * kb, QueueDepth: 2, DBConnections: 24},
		// {Workers: 12, BufferBytes: 1024 * kb, QueueDepth: 4, DBConnections: 12},
		// {Workers: 16, BufferBytes: 1024 * kb, QueueDepth: 4, DBConnections: 16},
		// {Workers: 20, BufferBytes: 1024 * kb, QueueDepth: 4, DBConnections: 20},
		// {Workers: 16, BufferBytes: 512 * kb, QueueDepth: 4, DBConnections: 16},
		// {Workers: 20, BufferBytes: 2048 * kb, QueueDepth: 2, DBConnections: 20},
	}
}

func rankResults(results []BenchmarkResult) {
	sort.Slice(results, func(i, j int) bool {
		return results[i].RecordsPerSecond > results[j].RecordsPerSecond
	})
}

func printRanking(results []BenchmarkResult) {
	fmt.Println("\n================ BENCHMARK RANKING ================")
	fmt.Printf(
		"%-5s %-8s %-10s %-7s %-15s %-15s\n",
		"Rank", "Workers", "Buffer KB", "Queue", "DB Connections", "Records/sec",
	)
	for i, r := range results {
		fmt.Printf(
			"%-5d %-8d %-10d %-7d %-15d %-15.2f\n",
			i+1, r.Config.Workers, r.Config.BufferBytes/1024, r.Config.QueueDepth,
			r.Config.DBConnections, r.RecordsPerSecond,
		)
	}
}