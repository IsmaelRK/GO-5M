# go-5m: carga massiva de CSV no PostgreSQL com COPY binário paralelo

Programa em Go que carrega um CSV grande (benchmark com **5 milhões de linhas / ~368 MB**) na tabela `person` do PostgreSQL o mais rápido possível, e ao mesmo tempo mede *onde* está o gargalo (CPU/parse ou banco).

Resultado de referência (24 workers, buffer de 2 MB, fila de 2, `UNLOGGED`, sem PK, sem UNIQUE, sem dedup, `SEQ_CACHE=10000`):

```
Processados=5000000 Inseridos=5000000 Ignorados=0 Tempo=377ms Registros/s=13257327.55
```

> **Leia a seção [Como interpretar o resultado](#como-interpretar-o-resultado-de-referência) antes de comparar esse número com qualquer outra coisa.** Ele mede a fase de `COPY` com várias proteções desligadas.

---

## Sumário

1. [Como executar](#como-executar)
2. [Premissas: schema e formato do CSV](#premissas-schema-e-formato-do-csv)
3. [Variáveis de ambiente](#variáveis-de-ambiente)
4. [Visão geral da arquitetura](#visão-geral-da-arquitetura)
5. [Decisões de projeto e trade-offs](#decisões-de-projeto-e-trade-offs)
6. [Tratamento de erros e garantias](#tratamento-de-erros-e-garantias)
7. [Métricas por worker](#métricas-por-worker)
8. [Como interpretar o resultado de referência](#como-interpretar-o-resultado-de-referência)
9. [Guia de tuning](#guia-de-tuning)
10. [Efeitos colaterais e avisos de segurança](#efeitos-colaterais-e-avisos-de-segurança)
11. [Limitações conhecidas](#limitações-conhecidas)
12. [Resumo dos trade-offs](#resumo-dos-trade-offs)

---

## Como executar

Comando usado no benchmark de referência:

```bash
go build . && CSV_PATH=/tmp/data.csv PK_INDEX=false UNIQUE_INDEX=false DEDUP=false SEQ_CACHE=10000 ./d-go-5m
```

(`d-go-5m` é o nome do binário gerado por `go build .`; ele depende do nome do módulo em `go.mod`.)

Outras formas úteis:

```bash
# Padrões: dedup em memória + UNLOGGED + recria PK e UNIQUE no final
go run .

# Carga "completa": o que você realmente quer em produção-like (índices recriados)
CSV_PATH=/tmp/data.csv ./d-go-5m

# CSV já garantidamente único (sem custo de dedup), mas com UNIQUE ao final
CSV_PATH=/tmp/data.csv DEDUP=false ./d-go-5m

# Apontando para outro Postgres
DATABASE_URL="postgres://user:pass@host:5432/db?sslmode=disable" ./d-go-5m
```

Dica do código: copie o CSV para dentro do container (`/tmp/data.csv`) e use `CSV_PATH`. O *bind mount* do Windows/Docker Desktop é lento e distorceria o benchmark com I/O que não tem relação com o que está sendo medido.

---

## Premissas: schema e formato do CSV

O schema **não faz parte do código**; abaixo está o que o programa pressupõe (inferido dos nomes das constraints e do `COPY`):

```sql
CREATE TABLE person (
    id              BIGSERIAL PRIMARY KEY,   -- constraint "person_pkey"
    nome            TEXT NOT NULL,
    data_nascimento DATE NOT NULL,
    profissao       TEXT,
    email           TEXT NOT NULL UNIQUE     -- constraint "person_email_key"
);
```

Requisitos reais impostos pelo código:

- A tabela se chama `person`, com as colunas `nome, data_nascimento, profissao, email` **com esses tipos** (a coluna de data precisa ser `date`; veja [COPY binário](#1-copy-binário-em-vez-de-insert-ou-copy-texto)).
- `id` tem *default* vindo de uma sequence (serial/bigserial/identity).
- Os nomes das constraints são os padrões do Postgres: `person_pkey` e `person_email_key`.

Formato do CSV:

```csv
<linha de cabeçalho, qualquer conteúdo>
Maria Silva,25/12/1990,Engenheira,maria.silva@example.com
```

- **Exatamente 4 colunas**, nesta ordem: `nome, data_nascimento, profissao, email`.
- Data em `DD/MM/YYYY`.
- **Uma linha = um registro** (sem quebra de linha dentro de campos).
- Aspas são aceitas, mas passam por um caminho lento (veja [Parse de CSV](#7-parse-de-csv-manual-com-fallback)).
- A primeira linha é **sempre** tratada como cabeçalho e descartada.

---

## Variáveis de ambiente

| Variável | Padrão | O que faz |
|---|---|---|
| `DATABASE_URL` | `postgres://dgo:dgo@postgres:5432/dgo?sslmode=disable` | DSN do Postgres |
| `CSV_PATH` | `data.csv` | Caminho do CSV |
| `DEDUP` | `true` | Deduplica e-mails em memória durante a carga. Use `false` se o CSV já for único |
| `UNLOGGED` | `true` | Carrega com a tabela `UNLOGGED` (sem WAL) |
| `PK_INDEX` | `true` | Recria `PRIMARY KEY (id)` ao final |
| `UNIQUE_INDEX` | `true` | Recria `UNIQUE (email)` ao final |
| `SEQ_CACHE` | `0` | Se `> 0`, executa `ALTER SEQUENCE ... CACHE n` na sequence do `id` (gera lacunas). **`0` não altera a sequence**: um valor deixado por execução anterior permanece. Use `1` para restaurar o comportamento padrão |
| `LOGGED_AFTER` | `false` | Ao final, volta a tabela para `LOGGED` (reescreve a tabela inteira) |
| `MAINT_WORKERS` | `4` | `max_parallel_maintenance_workers` usado na criação dos índices |

Valores booleanos aceitam o que `strconv.ParseBool` aceita (`true/false/1/0/t/f...`). Valor inválido **volta silenciosamente ao padrão**.

Os parâmetros de concorrência (workers, tamanho de buffer, fila, conexões) **não** são variáveis de ambiente: ficam em `generateConfigs()`, porque são o objeto do benchmark.

---

## Visão geral da arquitetura

```
                          data.csv  (367 MB)
   ┌───────────────┬───────────────┬─────── ... ───────┐
   │  chunk 0      │  chunk 1      │            chunk 23│   divisão por offset de bytes
   └──────┬────────┴──────┬────────┴───────────┬────────┘
          │               │                    │
      Worker 0        Worker 1     ...      Worker 23          (1 goroutine + 1 conexão cada)
          │
          │   ┌──────────────── por worker ─────────────────────────────┐
          │   │                                                         │
          │   │  PRODUTOR (goroutine do worker)                         │
          │   │   lê linha → parse → valida data → [dedup] → appendRow  │
          │   │        │                                                │
          │   │        │ buffer cheio (≥ BufferBytes)                   │
          │   │        ▼                                                │
          │   │   chan []byte  (capacidade = QueueDepth)                │
          │   │        │                                                │
          │   │        ▼                                                │
          │   │  CONSUMIDOR (goroutine do COPY)                         │
          │   │   chanReader (io.Reader) → PgConn.CopyFrom → Postgres   │
          │   │        │                                                │
          │   │        └── devolve buffer consumido ──► chan free ──┐   │
          │   │                                  ▲                  │   │
          │   │                                  └──────────────────┘   │
          │   └─────────────────────────────────────────────────────────┘
```

Fases de uma execução (`runBenchmark`):

1. **Inicialização**: pool, `TRUNCATE ... RESTART IDENTITY`, remove PK e UNIQUE, ajusta `CACHE` da sequence, `SET UNLOGGED`/`LOGGED`.
2. **Carga**: N workers em paralelo, cada um com **seu próprio `COPY` binário**, em **sua própria conexão**, sobre **seu próprio pedaço do arquivo**.
3. **Pós-carga** (opcional): recria PK e UNIQUE em uma conexão dedicada, com `maintenance_work_mem = 2GB` e índices paralelos; opcionalmente `SET LOGGED`.
4. **Relatório**: métricas por worker, tempos por fase e ranking.

---

## Decisões de projeto e trade-offs

### 1. COPY binário em vez de INSERT ou COPY texto

**O que faz:** abre `COPY person (...) FROM STDIN (FORMAT binary)` direto no protocolo (`conn.Conn().PgConn().CopyFrom`) e monta os bytes manualmente em `appendRow`.

**Formato binário montado pelo código:**

| Parte | Bytes | No código |
|---|---|---|
| Assinatura `PGCOPY\n\377\r\n\0` | 11 | `pgCopyHeader` |
| Flags | 4 (`0`) | `pgCopyHeader` |
| Tamanho da extensão do header | 4 (`0`) | `pgCopyHeader` |
| Por linha: nº de colunas | 2 (`4`) | início de `appendRow` |
| Por coluna: tamanho + dados | 4 + N | `appendRow` |
| Trailer | 2 (`0xFFFF`, i.e. `-1`) | fim de `copyChunkWorker` |

A data é um `int32` com **dias desde 2000-01-01** (a época do Postgres). Datas anteriores a 2000 geram valor negativo; `uint32(days)` preserva o complemento de dois, então funciona.

**Por que:**
- `INSERT` linha a linha é ordens de grandeza mais lento (round-trip, parse e plan por comando).
- `COPY` em texto obriga o servidor a *parsear* texto (inclusive a data `DD/MM/YYYY` → `date`) para cada linha, usando CPU do Postgres, que é justamente o recurso mais disputado numa carga paralela. No binário esse trabalho migra para o cliente (Go), que escala horizontalmente com os workers sem competir com os *backends* do Postgres.
- Ao usar `PgConn().CopyFrom` com um `io.Reader` próprio, evita-se o encoding por reflexão/tipos do `pgx.CopyFrom` (que recebe `[]any` por linha e aloca).

**Custos / trade-offs:**
- **Acoplamento forte ao schema**: se mudar o tipo de uma coluna (ex.: `date` → `timestamp`), o código precisa mudar junto. Um erro aqui costuma aparecer só como erro de "formato binário inválido" ou, pior, dado errado.
- O binário é **maior** que o CSV (prefixos de 4 bytes por campo + header por linha). Nos logs: 24 × ~16,9 MB ≈ 406 MB trafegados para um arquivo de 368 MB. Em rede lenta isso pesa; em localhost/container, não.
- Strings são enviadas como bytes crus: precisam ser texto válido para o encoding do banco (UTF-8) e não podem conter `\0`. Campo vazio vira string vazia, **nunca `NULL`** (para `NULL` seria necessário enviar tamanho `-1`).
- Depurar é mais difícil do que com texto.

---

### 2. Divisão do arquivo por faixas de bytes (um chunk por worker)

**O que faz:** o arquivo (sem o cabeçalho) é dividido em `Workers` faixas de tamanho igual **em bytes**. Cada worker abre o arquivo por conta própria, faz `Seek` e processa seu pedaço.

**O alinhamento nas bordas de linha** é a parte sutil. Regra efetiva: *uma linha pertence ao worker em cujo intervalo `[chunkStart, chunkEnd)` ela **começa***.

- Worker `i > 0` faz `Seek(chunkStart - 1)` e descarta tudo até o próximo `\n`. O `-1` é essencial: se a linha começar **exatamente** em `chunkStart`, o byte anterior é o `\n` da linha anterior; o descarte consome só esse `\n` e a linha é preservada. Sem o `-1`, essa linha seria descartada por um worker e (por não começar no chunk anterior) ficaria sem dono, **perdendo um registro**.
- O laço roda enquanto `pos < chunkEnd`: a última linha que **começa** antes de `chunkEnd` é lida **inteira**, mesmo que cruze a fronteira. O worker seguinte, ao descartar até o primeiro `\n`, pula exatamente o resto dessa linha. Resultado: **sem sobreposição e sem buracos**.
- O worker 0 começa em `headerEnd` e não descarta nada.

**Por que:**
- **Zero coordenação**: nenhum "dispatcher" de linhas, nenhum canal compartilhado, nenhum lock. Cada worker lê sequencialmente o seu trecho (bom para *readahead* do SO).
- Não precisa de uma passada prévia para indexar linhas.

**Custos / trade-offs:**
- **Pressupõe uma linha por registro.** Campo entre aspas contendo `\n` quebraria o alinhamento (e o parse).
- Os chunks têm o mesmo tamanho em **bytes**, não em **linhas**. Como as linhas variam de tamanho, há pequeno desbalanceamento; nos logs, de ~207,7k a ~211,9k registros por worker (~2%). Aceitável; o worker mais lento define o tempo total (o tempo é o do último worker a terminar).
- Se o arquivo for pequeno demais para o número de workers, alguns terminam sem trabalho (`pos >= chunkEnd` → retorna cedo).
- Linha final sem `\n` é tratada corretamente (processa a linha e sai ao ver `io.EOF`).

---

### 3. Pipeline produtor/consumidor com pool de buffers reaproveitados

**O que faz:** em cada worker há duas goroutines:

- **Produtor** (a do próprio worker): lê, parseia, valida e acumula linhas binárias em um buffer. Quando o buffer atinge `BufferBytes`, envia-o pelo canal `ch`.
- **Consumidor**: uma goroutine executando **um único `CopyFrom` longo**, lendo de `ch` por meio de `chanReader`.

**Por que:**
- **Sobrepõe CPU e I/O.** Enquanto o Postgres/rede consome o buffer *N*, o Go já está parseando o buffer *N+1*. Sem isso, o tempo seria a *soma* de parse + envio, não o *máximo*.
- **Backpressure natural.** A fila tem capacidade `QueueDepth`; se o banco é lento, o produtor bloqueia em vez de acumular memória sem limite.
- **Um `COPY` por worker** (não um por buffer): evita o custo de iniciar/finalizar o comando e de transação repetidamente. Cada worker gera um fluxo binário completo (header + linhas + trailer).

**O pool de buffers (`free`):**
- São criados `QueueDepth + 2` buffers por worker: 1 em preenchimento no produtor + `QueueDepth` na fila + 1 sendo lido pelo `chanReader`.
- Cada buffer tem capacidade `BufferBytes + bufferSlack` (64 KB de folga) para que a **última linha que ultrapassa o limite não force realocação** do slice.
- Quando o `chanReader` termina de ler um buffer, devolve-o ao canal `free` (com `select`/`default`, nunca bloqueia). O produtor pega de `free` o próximo buffer livre.
- Efeito: **nenhuma alocação em regime estável** → quase nenhum lixo para o GC (ver [item 8](#8-gc-ajustado)).

**Detalhe do `chanReader`:** `PgConn.CopyFrom` recebe um `io.Reader`. O `chanReader` adapta o canal a essa interface: serve bytes do buffer corrente e, ao esgotá-lo, devolve-o ao pool e espera o próximo. Fechar `ch` produz `io.EOF`, que encerra o `COPY`. Ele também cronometra quanto tempo ficou esperando (`ConsumerWait`).

**Memória fixa estimada** (config de referência: 24 workers, 2 MB, fila 2):

```
24 workers × (2 + 2) buffers × (2048 KB + 64 KB) ≈ 198 MiB   (buffers do pipeline)
24 workers × 1 MiB                                ≈  24 MiB   (bufio.Reader de leitura)
```

**Custos / trade-offs:**
- Buffers maiores → menos chamadas e menos *syscalls*, mas mais memória e maior latência até o primeiro byte chegar ao banco (cada buffer precisa encher antes de ser enviado).
- Fila maior → absorve melhor oscilações de velocidade entre parse e banco, ao custo de memória. Com `QueueDepth=2` o pipeline é enxuto. Aumentar a fila ajuda quando a espera é **irregular** (picos de jitter); se `ProducerWait` for alto de forma **consistente**, como no benchmark de referência, a fila já está sempre cheia e aumentá-la só gasta memória.
- Mais goroutines e canais = mais complexidade, e um ponto delicado de sincronização (veja [Tratamento de erros](#tratamento-de-erros-e-garantias)).

---

### 4. Um worker = uma conexão = uma transação

**O que faz:** cada worker faz `pool.Acquire` e segura a conexão durante toda a carga do seu chunk. O pool é configurado com `MaxConns = DBConnections` e `MinConns = Workers` (conexões já "quentes", sem custo de *handshake* durante a medição). A validação exige `DBConnections >= Workers`, senão haveria worker esperando conexão indefinidamente.

**Por que:** o `COPY` é uma operação com estado numa conexão; paralelismo só existe com várias conexões. N conexões escrevendo ao mesmo tempo permitem ao Postgres usar vários núcleos (um *backend* por conexão).

**Custos / trade-offs:**
- O `max_connections` do Postgres precisa comportar `DBConnections` (o padrão é 100).
- Mais conexões ≠ mais rápido: acima do número de núcleos efetivamente disponíveis, os backends passam a disputar CPU, I/O e *locks* (relation extension, WAL, sequence). Existe um ponto ótimo, e é para encontrá-lo que existe o benchmark com `generateConfigs()`.
- **Atomicidade global não existe**: veja [Tratamento de erros](#tratamento-de-erros-e-garantias).

---

### 5. Tabela `UNLOGGED` durante a carga

**O que faz:** `ALTER TABLE person SET UNLOGGED` antes da carga (após o `TRUNCATE`, com a tabela vazia, então é praticamente instantâneo). Opcionalmente `SET LOGGED` ao final (`LOGGED_AFTER=true`).

**Por que:** escritas em tabela `UNLOGGED` **não geram WAL**. WAL costuma ser o maior custo de I/O de uma carga em massa.

**Custos / trade-offs (importantes):**
- **Sem durabilidade**: se o Postgres cair no meio ou logo depois, a tabela é **truncada automaticamente** na recuperação.
- **Não é replicada** para *standbys* (replicação física).
- `ALTER TABLE ... SET LOGGED` **reescreve a tabela inteira e grava tudo no WAL**; ou seja, paga-se depois o custo que foi evitado antes. Por isso `LOGGED_AFTER` é opcional e, na prática, só compensa se o ganho no `COPY` for maior que o custo da reescrita **e** você de fato precisar da tabela durável. O tempo aparece separado como `SET LOGGED` no relatório.
- Pode falhar se houver chaves estrangeiras envolvendo tabelas `LOGGED`.
- Com `UNLOGGED=false` o benchmark mede a carga durável "de verdade".

Use `UNLOGGED` para **benchmark, ETL reproduzível, tabelas de staging**. Não use se perder a tabela em caso de falha for inaceitável.

---

### 6. PK e UNIQUE removidos antes da carga e recriados no final

**O que faz:** antes da carga, `DROP CONSTRAINT` de `person_pkey` e `person_email_key`. Depois, `ADD CONSTRAINT` de cada uma, **cronometrada separadamente**, numa conexão com `maintenance_work_mem = 2GB` e `max_parallel_maintenance_workers = MAINT_WORKERS`.

**Por que:**
- Manter um índice B-tree durante a carga significa **uma inserção na árvore por linha**, com navegação, *splits* de página, contenção de *locks* entre as 24 conexões e (se logado) mais WAL. Para o `UNIQUE (email)` há ainda a **checagem de unicidade a cada linha**, que exige ler páginas do índice, com acesso essencialmente aleatório.
- Criar o índice **uma vez, no final**, faz o Postgres **ordenar os dados e construir a árvore em bloco**, de forma sequencial e **paralelizável** (índices B-tree suportam *parallel build*). Em geral é muito mais rápido do que a manutenção incremental.

**Custos / trade-offs:**
- **Violações só aparecem no final.** Se `DEDUP=false` e o CSV tiver e-mails repetidos, a carga inteira roda e **só então** o `ADD CONSTRAINT ... UNIQUE` falha, depois de todo o tempo gasto. Por isso existe o `DEDUP`.
- Durante a carga a tabela fica **sem PK e sem unicidade**: leituras concorrentes não devem contar com essas garantias.
- `maintenance_work_mem = 2GB` está **fixo no código**. É por sessão, então só afeta essa conexão, mas exige que a máquina tenha essa memória disponível. O paralelismo efetivo também é limitado por configurações do servidor (`max_worker_processes`, `max_parallel_workers`) e pelo tamanho da tabela.
- O tempo total passa a incluir a construção dos índices (`PK index build`, `UNIQUE index build`). **Comparar uma execução com índices e outra sem é comparar coisas diferentes.**
- Observação: o `SET` de sessão fica na conexão devolvida ao pool; como o programa encerra o pool em seguida (`pool.Close()`), não há vazamento relevante.

---

### 7. Parse de CSV manual, com fallback

**O que faz (`parseCSVLine`):**
- **Caminho rápido**: um único *scan* do slice da linha procurando vírgulas; devolve **subfatias da própria linha** (sem alocação, sem cópia). Exige exatamente 3 vírgulas.
- **Caminho lento**: ao encontrar qualquer `"`, delega para `encoding/csv` (`parseQuotedLine`), que aloca strings e converte de volta para `[]byte`.

**Por que:** `encoding/csv` é correto e completo, mas aloca bastante e é lento para dezenas de milhões de linhas. Para um CSV "limpo" (sem aspas) o caminho rápido evita praticamente toda alocação.

**Segurança de usar fatias do buffer interno:** `readLineFast` usa `bufio.Reader.ReadSlice`, que devolve uma fatia do buffer interno, **válida apenas até a próxima leitura**. Isso é seguro aqui porque `appendRow` **copia os bytes imediatamente** para o buffer do COPY, e o dedup só guarda o *hash*, nunca a fatia. Se uma linha for maior que o buffer do `bufio` (1 MiB), `readLineFast` cai para `ReadBytes` e copia.

**Custos / trade-offs:**
- O caminho rápido **não interpreta nada**: espaços ao redor dos campos não são removidos, e vírgula dentro de campo sem aspas é lida como separador.
- A presença de aspas ativa o caminho lento **por linha**; um CSV cheio de aspas perde boa parte do ganho.
- Campos com quebra de linha entre aspas **não são suportados** (a leitura é orientada a linha; veja [item 2](#2-divisão-do-arquivo-por-faixas-de-bytes-um-chunk-por-worker)).
- **BOM UTF-8 no início do arquivo não é tratado**, mas como o cabeçalho é descartado, só afetaria se o arquivo não tivesse cabeçalho.

**Política de erro assimétrica (intencional):**
- Linha com número de colunas errado → **erro fatal**, aborta a carga inteira (formato quebrado indica problema estrutural no arquivo).
- Data inválida → linha **ignorada e contada** em `Invalid dates` (problema de dado, não de formato).

---

### 8. Conversão de data feita à mão

**O que faz (`parseDateDays` + `daysFromCivil`):** valida `DD/MM/YYYY` caractere a caractere (incluindo dias por mês e **anos bissextos**) e converte para "dias desde 2000-01-01" com o algoritmo `days_from_civil` de Howard Hinnant.

**Por que:**
- `time.Parse` aloca e é lento em 5M de linhas; o parse manual não aloca.
- O Postgres no formato binário exige o número de dias, não a string, então a conversão é obrigatória de qualquer forma.
- O algoritmo de Hinnant é aritmética inteira pura, sem tabelas nem *loops*. A constante `719468` leva a contagem à época de 1970-01-01 e `10957` (dias entre 1970 e 2000) ajusta para a época do Postgres.

**Custos / trade-offs:**
- Código mais "denso" e mais difícil de revisar do que `time.Parse`. Vale ter testes unitários próprios (datas limites, 29/02 em anos bissextos e não bissextos, 1900, 2000, datas pré-2000).
- Só aceita um formato (`DD/MM/YYYY`) e anos `>= 1`.
- Linhas com data inválida são descartadas **sem registrar qual linha**: só o contador `Invalid dates` indica que aconteceu.

---

### 9. Deduplicação de e-mails em memória por hash de 64 bits (opcional)

**O que faz:** antes de enviar a linha, calcula `maphash.Bytes` do e-mail e consulta/insere o hash em um conjunto. Se o hash já existe, a linha é descartada (`Dups`).

**Estrutura (`shardedDedup`):**
- **256 shards**, cada um com seu `sync.Mutex` e seu `map[uint64]struct{}`. O shard é escolhido pelos 8 bits mais altos do hash (`h >> 56`). Com 24 workers concorrendo, a chance de dois acessarem o mesmo shard ao mesmo tempo é baixa → **contenção mínima**.
- **Padding de 40 bytes** por shard para evitar *false sharing* (dois mutexes na mesma linha de cache de CPU, o que faria núcleos invalidarem o cache um do outro).
- **Chave `uint64`, valor `struct{}`**: o mapa **não contém ponteiros**. O GC do Go não precisa varrer o conteúdo de mapas sem ponteiros, o que é crucial com dezenas de milhões de entradas.
- Mapas **pré-dimensionados** (`estRows = dataSize/75` linhas; `/256` por shard) para evitar *rehash* durante a carga. Se `DEDUP=false`, nada é pré-alocado.
- `maphash` com semente aleatória por execução: rápido (usa instruções de hardware) e resistente a *hash flooding*.

**Por que existe:** como o `UNIQUE (email)` só é criado no final, sem dedup uma duplicata só seria descoberta após carregar tudo. A dedup em memória garante que **o conjunto carregado é único**, e portanto a criação do índice não falha.

**Custos / trade-offs (leia com atenção):**
- **Colisão de hash = linha válida descartada silenciosamente.** Com 64 bits, a probabilidade é da ordem de `n² / 2⁶⁵` (comentário do código: para 50 M de linhas, ~1e-4). Pequena, mas **não zero**, e o erro seria contado como "duplicata". Se isso for inaceitável, troque a chave por `[2]uint64` (hash de 128 bits), ao custo do dobro de memória por entrada.
- **Memória**: cresce linearmente com o número de e-mails únicos (8 bytes de chave mais overhead do mapa por entrada). Para dezenas de milhões de linhas, na ordem de gigabytes.
- **Não determinístico**: quando há duplicatas, "quem ganha" (qual linha é carregada) depende do escalonamento entre workers, **não** da ordem do arquivo. O mesmo vale para a ordem dos `id`s (veja `SEQ_CACHE`).
- A comparação é por **bytes exatos**, igual ao `UNIQUE` padrão do Postgres: `A@x.com` e `a@x.com` são diferentes para ambos. Se o seu índice for `citext` ou sobre `lower(email)`, a dedup precisa normalizar antes.
- A ordem do `switch` importa: a data é validada **antes** da dedup, então uma linha com data inválida **não** "consome" o e-mail.
- Custa CPU e memória a cada linha. **No benchmark de referência está desligada** (`DEDUP=false`), assumindo um CSV já único.

---

### 10. `SEQ_CACHE` (cache da sequence do `id`)

**O que faz:** `ALTER SEQUENCE ... CACHE n` (sequence descoberta com `pg_get_serial_sequence`). Só é executado se `SEQ_CACHE > 0`.

**Por que:** com `id` vindo de sequence e 24 conexões inserindo, cada `nextval()` disputa a mesma sequence. Com `CACHE n`, cada sessão reserva um bloco de `n` valores de uma vez e consome localmente, reduzindo drasticamente a contenção e o trabalho na sequence.

**Valor usado no benchmark de referência: `10000`.** Cada worker insere ~208 mil linhas, então cada conexão busca ~21 blocos de 10.000 (cerca de 500 acessos à sequence no total, em vez de 5 milhões). A regra prática para escolher `n`: bem maior que 1 (para amortizar o acesso à sequence) e bem menor que o número de linhas por worker (para manter as lacunas pequenas).

**Custos / trade-offs:**
- **Lacunas nos ids, mas pequenas com `10000`.** Ao fechar a conexão, o que sobrou do último bloco é perdido (até 9.999 ids por conexão). Para 5 milhões de linhas, o maior `id` fica entre 5.000.000 e ~5.240.000 (pior caso: 5.000.000 + 24 × 9.999). Com o valor anterior de `500000` (um bloco enorme por worker) o maior `id` chegava perto de 11–12 milhões.
- **Os `id`s não seguem a ordem do arquivo.** Cada worker consome blocos de 10.000 ids alternados com os dos outros workers, então os ids ficam intercalados em "faixas" de 10.000.
- **A alteração persiste** no banco após a execução; inserções futuras também terão saltos (de até `n`). Restaure com `SEQ_CACHE=1` ou `ALTER SEQUENCE ... CACHE 1`.
- **Pegadinha:** `SEQ_CACHE=0` significa "não mexer", **não** "cache = 1". Se uma execução anterior deixou `CACHE 10000`, rodar com `SEQ_CACHE=0` mantém `10000`. Isso contamina comparações A/B se você não perceber.
- Se os ids precisarem ser densos e ordenados, não use cache (garanta `CACHE 1`) e aceite a contenção na sequence.
- **O custo real da sequence neste cenário foi medido.** `SEQ_CACHE` realmente ajuda, e apresenta ganhos significativos `SEQ_CACHE=1` vs `SEQ_CACHE=10000` (Obtive uma diferença de ~2.7**s** para ~400**ms**).

---

### 11. `synchronous_commit = off` por conexão

**O que faz:** em `AfterConnect`, executa `SET synchronous_commit = off`.

**Por que:** o commit não espera o WAL ser descarregado em disco.

**Trade-off honesto:** aqui o efeito é **pequeno**: cada worker faz um único `COPY` (uma transação), logo há apenas ~24 commits no total, e com `UNLOGGED` quase não há WAL de dados. É uma configuração barata e inofensiva para o contexto, mas **não é uma das alavancas principais**. Em caso de falha do servidor, o pior caso é perder as últimas transações confirmadas (sem corrupção). Se estiver com `UNLOGGED=false` e precisar de durabilidade imediata, remova.

---

### 12. GC ajustado

`debug.SetGCPercent(400)`: o GC só dispara quando o *heap* cresce 400% desde a última coleta. Troca **memória por menos pausas e menos CPU de GC**.

Justificativa: o programa quase não gera lixo em regime estável (buffers reaproveitados, parse sem alocação, dedup sem ponteiros). O que existe de heap é de longa duração (buffers e mapas). Coletas frequentes seriam trabalho desperdiçado.

Custo: o uso de memória pode chegar a ~5× o heap vivo em picos. Se rodar num container com limite de memória justo, reduza esse valor ou configure `GOMEMLIMIT`.

---

### 13. `TRUNCATE ... RESTART IDENTITY` a cada execução

Garante **estado inicial idêntico** em cada configuração testada (tabela vazia, `id` recomeçando em 1), o que torna os resultados comparáveis entre si. Também permite fazer `SET UNLOGGED/LOGGED` instantaneamente (tabela vazia).

**Custo:** **apaga todos os dados da tabela `person`**. É uma ferramenta de benchmark/carga inicial, não de carga incremental.

---

## Tratamento de erros e garantias

**Cancelamento em cascata.** O erro de um worker chama `cancel()` no contexto raiz, que interrompe todos os outros. Erros `context.Canceled` são filtrados para que **só a causa raiz** seja reportada (`workerErrors` é um canal com buffer = nº de workers, então nunca bloqueia).

**Sincronização cuidadosa entre produtor e consumidor.** As métricas (`m`) são escritas por duas goroutines: o produtor e a do `COPY`. Para evitar *data race*, o consumidor só escreve `CopyTotal` e `Inserted` **antes** de publicar em `errc`, e o produtor só os lê **depois** de `<-errc`. Por isso as funções `abort` e `fail` esperam o consumidor terminar **antes** de devolver `m`. O erro devolvido por `abort` prioriza o erro do produtor (se não for um cancelamento) e, caso contrário, o do COPY.

**Sem deadlock em falha.** Se o `CopyFrom` falhar, o consumidor chama `wcancel()`, o que desbloqueia o produtor que estivesse esperando em `getBuf`/`sendBuf`. Se o produtor falhar, ele chama `abort`, que cancela o contexto e faz o `chanReader` sair do `Read`. Um cancelamento no meio de um `CopyFrom` pode levar o `pgconn` a fechar a conexão, e nesse caso o pool a descarta.

**Contagem confiável.** `Inserted` vem do *command tag* do servidor (`tag.RowsAffected()`), não de um contador local. Assim, `Records == Inserted + Dups + InvalidDates` serve como verificação de consistência (no resultado de referência: 5.000.000 = 5.000.000 + 0 + 0).

**⚠️ Não há atomicidade global.** Cada worker é uma transação independente:

- Se um worker falhar, os que **ainda estão em andamento** são cancelados (rollback), mas os que **já terminaram** já fizeram *commit*. A tabela pode ficar **parcialmente carregada**.
- Isso é consequência direta do paralelismo por múltiplas conexões: não há como várias conexões participarem da mesma transação de escrita.
- Mitigações possíveis (não implementadas): carregar em uma tabela de *staging* e trocar/`INSERT ... SELECT` ao final; ou, simplesmente, tratar a carga como "tudo ou nada" via `TRUNCATE` e nova tentativa (que é o que o benchmark já faz).

---

## Métricas por worker

| Métrica | Significado |
|---|---|
| `Records` | Linhas lidas do chunk |
| `Inserted` | Linhas confirmadas pelo servidor (*command tag* do COPY) |
| `Dups` | Descartadas pela dedup |
| `Invalid dates` | Descartadas por data inválida |
| `Buffers` / MB / MB/s | Buffers enviados, volume binário e vazão **sobre o tempo de COPY** |
| `File seek` | Custo de posicionar o worker no arquivo |
| `Pool acquire` | Tempo para obter conexão |
| **`ProducerWait`** | Tempo do produtor **bloqueado** esperando buffer livre / fila com espaço |
| **`ConsumerWait`** | Tempo do COPY **ocioso** esperando dados do produtor |
| `COPY total` | Duração do `CopyFrom` |
| `Worker total` | Duração total do worker |

**Regra de leitura:**

- **`ProducerWait` alto** → o consumidor (Postgres/rede) não dá conta: **gargalo no banco**. Mais CPU de parse não ajuda.
- **`ConsumerWait` alto** → o Postgres espera o Go preparar dados: **gargalo no parse/dedup**. Otimizar o parse, ou adicionar workers, ajuda.
- Os dois baixos e desbalanceados → o sistema está bem equilibrado; o limite passou a ser outro recurso (CPU total da máquina, disco, rede).

Note que `ProducerWait` inclui a espera inicial de pegar buffers livres e `ConsumerWait` inclui o tempo até o primeiro buffer encher: um pouco de espera inicial é inevitável.

---

## Como interpretar o resultado de referência

```
Arquivo:           367,76 MB, 5.000.000 linhas
Config:            24 workers, buffer 2048 KB, fila 2, 24 conexões
Flags:             PK_INDEX=false UNIQUE_INDEX=false DEDUP=false SEQ_CACHE=10000
Tempo (carga):     377 ms
Vazão:             ≈ 13,26 milhões de registros/s  (≈ 975 MB/s de CSV)
```

**O que o cronômetro inclui:** o tempo de 377 ms começa **depois** da inicialização (ping, `TRUNCATE`, `DROP CONSTRAINT`, `SET UNLOGGED`, que somaram ~94 ms nesta execução e **não** entram na conta) e termina ao fim da carga e dos índices (aqui desligados). O worker mais lento (worker 4, 376,9 ms) define o tempo total.

### Diagnóstico: o gargalo está no lado do Postgres

Médias calculadas a partir das métricas por worker desta execução:

| Métrica | Faixa entre workers | Média | Leitura |
|---|---|---|---|
| `Worker total` | 306 – 377 ms | ≈ 351 ms | Workers bem balanceados |
| `COPY total` | 288 – 362 ms | ≈ 330 ms | |
| **`ProducerWait`** | 82 – 201 ms | **≈ 149 ms (≈ 42% do tempo do worker)** | O produtor passa quase metade do tempo **bloqueado**, esperando o COPY liberar buffer |
| **`ConsumerWait`** | 0,04 – 33 ms | **≈ 5 ms (< 2%)** | O COPY **quase nunca** fica esperando dados; em 13 dos 24 workers ficou abaixo de 1 ms |
| Vazão por worker | 46 – 59 MB/s (binário, sobre `COPY total`) | ≈ 51 MB/s | |

Pela regra de leitura das métricas, o padrão `ProducerWait` alto + `ConsumerWait` ≈ 0 indica que **o consumidor (COPY → rede → Postgres) é o fator limitante**: o parse em Go produz dados mais rápido do que o Postgres consegue absorver, e o pipeline fica com a fila sempre cheia. Ou seja, **o lado Go tem folga**.

Uma estimativa grosseira dessa folga: descontando o `ProducerWait`, cada worker gasta ≈ 200 ms ativos para parsear ~208 mil linhas, algo como ~1 milhão de linhas/s por worker quando não está bloqueado.

**O que as métricas NÃO dizem:** *por que* o Postgres limita a vazão. As candidatas plausíveis são CPU dos 24 *backends* (provavelmente competindo pelos mesmos núcleos que o Go, se rodam na mesma máquina/container), extensão da relação (*relation extension lock*) e escrita de páginas no heap, e I/O. Para separar essas hipóteses, olhe `pg_stat_activity.wait_event` durante a carga, a CPU do container do Postgres e o número de núcleos disponíveis.

### O que isso implica para o tuning

- **Otimizar o parse não vai aumentar a vazão** enquanto o Postgres for o limite.
- **Aumentar `QueueDepth` ou `BufferBytes` tende a não ajudar:** o consumidor já nunca fica sem dados.
- **Aumentar `Workers` só ajuda se o Postgres ainda tiver CPU/I/O sobrando.** Se estiver saturado, mais conexões só aumentam a contenção.
- **Teste reduzir `Workers`** (as configurações de 12, 16 e 20 já estão comentadas em `generateConfigs()`). Se a vazão ficar praticamente igual com menos workers, o banco está saturado e você pode economizar conexões e memória sem perder desempenho.

### Comparação com a execução anterior (`SEQ_CACHE=500000`)

| | Execução A | Execução B (referência) |
|---|---|---|
| `SEQ_CACHE` | 500000 | 10000 |
| Tempo | 436 ms | **377 ms** |
| Registros/s | 11.455.237 | **13.257.328** |
| Vazão (CSV) | ≈ 843 MB/s | ≈ 975 MB/s |
| `COPY total` (faixa) | 307 – 428 ms | 288 – 362 ms |
| `ProducerWait` (faixa) | 58 – 170 ms | 82 – 201 ms |
| `ConsumerWait` (faixa) | 14 – 93 ms | 0,04 – 33 ms |
| Maior `id` esperado | ~11–12 milhões | ≤ ~5,24 milhões |

Leituras possíveis, com cautela:

- Na execução B o `ConsumerWait` praticamente zerou e o `ProducerWait` subiu: o COPY ficou **mais saturado** e o gargalo ficou mais claramente no banco.
- **Não dá para atribuir os ~13% de melhora ao `SEQ_CACHE`.** São **uma execução de cada**, e com `500000` ou `10000` a contenção na sequence já é pequena (na A, um bloco por worker; na B, ~21 blocos por worker). Os tempos de inicialização também variaram (por exemplo, o `Ping` foi de 25 ms para 52 ms e o `TRUNCATE` de 22 ms para 36 ms), o que sugere que o estado da máquina não foi idêntico entre as duas.
- **O que a comparação sustenta com segurança:** reduzir o cache de `500000` para `10000` **não prejudicou** o desempenho e **encolheu as lacunas de ids** de ~12 milhões para ~5,2 milhões.
- Para tirar conclusões sobre desempenho, repita cada configuração várias vezes (≥ 5) e compare a **mediana**; a primeira rodada pode se beneficiar (ou sofrer) de estado de cache do SO.

### Ressalvas para não se enganar com o número

1. A execução usou `PK_INDEX=false UNIQUE_INDEX=false`. O tempo **não inclui a construção dos índices**, e a tabela **não tem PK nem UNIQUE** ao final. Não é uma tabela "pronta para uso".
2. `UNLOGGED=true` (padrão): sem WAL e sem durabilidade.
3. `DEDUP=false`: nenhum custo de dedup (e nenhuma garantia de unicidade além da do CSV).
4. `SEQ_CACHE=10000`: contenção de sequence praticamente eliminada, ao custo de pequenas lacunas nos ids.
5. Arquivo em `/tmp` dentro do container e provavelmente já no *page cache* do SO (hipótese não verificada): a leitura de disco tende a não ser um fator.
6. O throughput divide `RecordsProcessed` (inclui ignorados) pelo tempo total; com índices habilitados, esse tempo cresce.
7. O resultado vale para esta máquina/ambiente. Em outro hardware (outros núcleos, disco, Postgres em rede), o gargalo pode ser outro: **releia as métricas** em vez de assumir o mesmo diagnóstico.

Para um número honesto de "carga completa e durável", rode com os padrões (índices ligados), `UNLOGGED=false` ou `LOGGED_AFTER=true`, e compare os tempos de cada fase impressos em `TEMPO TOTAL`.

---

## Guia de tuning

Os parâmetros de concorrência ficam em `generateConfigs()` (há outras combinações comentadas, prontas para testar):

| Parâmetro | Aumentar quando… | Custo |
|---|---|---|
| `Workers` | `ConsumerWait` alto e ainda há CPU ociosa | Mais conexões, mais memória, mais contenção no Postgres; ótimo costuma ficar perto do nº de núcleos disponíveis |
| `BufferBytes` | Muitas chamadas pequenas; quer menos overhead por buffer | Mais memória; maior latência até o primeiro envio |
| `QueueDepth` | `ProducerWait` com picos irregulares (jitter entre parse e banco) | Mais memória |
| `DBConnections` | Deve ser `>= Workers`; sobrar ao menos 1 ajuda a operações auxiliares | `max_connections` do servidor |
| `SEQ_CACHE` | Contenção na sequence com muitos workers | Lacunas e desordem nos ids |
| `MAINT_WORKERS` | Índices demoram e há núcleos livres | Disputa com outros processos |

Metodologia sugerida: altere **uma variável por vez**, rode cada configuração mais de uma vez (o cache do SO afeta a primeira) e observe `ProducerWait`/`ConsumerWait` antes de decidir.

---

## Efeitos colaterais e avisos de segurança

Este programa **modifica o schema e apaga dados**. Use apenas em ambiente de desenvolvimento/benchmark ou numa carga inicial controlada.

- `TRUNCATE TABLE person RESTART IDENTITY`: **apaga todos os dados**.
- `DROP CONSTRAINT person_pkey` e `person_email_key`: **permanecem removidos** se `PK_INDEX=false`/`UNIQUE_INDEX=false`. O programa não restaura sozinho, e uma falha no meio da execução também as deixa removidas.
- `ALTER TABLE ... SET UNLOGGED`: a tabela **continua `UNLOGGED`** ao final (a menos que `LOGGED_AFTER=true`). Ela é perdida em caso de *crash* e não é replicada.
- `ALTER SEQUENCE ... CACHE n`: **persiste** após a execução. `SEQ_CACHE=0` não desfaz; para restaurar use `SEQ_CACHE=1` ou `ALTER SEQUENCE ... CACHE 1`.
- O DSN padrão contém credenciais de desenvolvimento (`dgo:dgo`); em outros ambientes use `DATABASE_URL`.

---

## Limitações conhecidas

- Um registro por linha; campos com quebra de linha entre aspas não são suportados.
- Cabeçalho obrigatório (sempre descartado). BOM e *line endings* além de `\n`/`\r\n` não são tratados.
- Exatamente 4 colunas; qualquer linha com número diferente **aborta toda a carga**.
- Datas em `DD/MM/YYYY` apenas; inválidas são descartadas sem indicar qual linha.
- Colisão de hash de 64 bits na dedup pode descartar uma linha válida (probabilidade muito baixa).
- Sem atomicidade global (carga parcial em caso de falha).
- Formato binário fortemente acoplado ao schema (tipos e ordem das colunas).
- Valores `NULL` não são gerados (campos vazios viram string vazia).
- `maintenance_work_mem = 2GB` fixo no código.
- Config de benchmark (workers/buffers/fila) só muda editando o código.

---

## Resumo dos trade-offs

| Decisão | Ganho | Custo / risco |
|---|---|---|
| COPY binário | Tira parse do servidor; muito mais rápido | Acoplado ao schema; maior volume trafegado |
| Chunks por byte-offset | Zero coordenação, leitura sequencial | Exige 1 registro por linha; leve desbalanceamento |
| Pipeline + pool de buffers | Sobrepõe CPU e I/O; sem alocação em regime; backpressure | Mais complexidade e sincronização; memória fixa |
| 1 conexão/transação por worker | Paralelismo real no Postgres | Sem atomicidade global; limite de conexões |
| `UNLOGGED` | Sem WAL | Sem durabilidade/replicação; `SET LOGGED` reescreve tudo |
| Índices recriados no final | Build em bloco e paralelo, bem mais rápido | Violação só descoberta no fim; tabela sem constraints na carga |
| Parse manual de CSV | Quase sem alocação | Não suporta quebra de linha em campo; aspas caem no caminho lento |
| Parse manual de data | Sem alocação; direto para dias do Postgres | Código denso; um formato só; datas ruins descartadas sem rastro |
| Dedup por hash 64 bits em shards | Evita falha tardia no UNIQUE; GC não varre | Colisão rara; memória; resultado não determinístico |
| `SEQ_CACHE` | Elimina contenção na sequence | Lacunas e desordem nos ids; alteração persiste |
| `synchronous_commit=off` | Commit sem esperar flush | Ganho pequeno aqui; pode perder últimas transações em crash |
| `SetGCPercent(400)` | Menos CPU gasta em GC | Mais memória |
| `TRUNCATE ... RESTART IDENTITY` | Execuções comparáveis | Apaga todos os dados |