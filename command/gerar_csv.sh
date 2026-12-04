#!/usr/bin/env bash
# Gera o mesmo CSV de command/gerar_csv.ps1.
# Uso: ./command/gerar_csv.sh [-t TOTAL] [-o ARQUIVO]
set -euo pipefail

TOTAL=5000000
SAIDA="data.csv"

while [[ $# -gt 0 ]]; do
  case "$1" in
    -t|--total)
      TOTAL="$2"
      shift 2
      ;;
    -o|--saida)
      SAIDA="$2"
      shift 2
      ;;
    -h|--help)
      echo "Uso: $0 [-t TOTAL] [-o ARQUIVO]"
      exit 0
      ;;
    *)
      echo "Opção desconhecida: $1" >&2
      echo "Uso: $0 [-t TOTAL] [-o ARQUIVO]" >&2
      exit 1
      ;;
  esac
done

if ! [[ "$TOTAL" =~ ^[1-9][0-9]*$ ]]; then
  echo "TOTAL precisa ser um inteiro maior que zero." >&2
  exit 1
fi

python3 - "$TOTAL" "$SAIDA" <<'PY'
import sys
import unicodedata
from datetime import date, timedelta
from random import Random

total = int(sys.argv[1])
saida = sys.argv[2]

nomes = [
    "Ana", "Maria", "João", "Pedro", "Lucas", "Julia", "Carla", "Rafael",
    "Fernanda", "Bruno", "Gabriela", "Thiago", "Mariana", "Felipe", "Larissa",
    "Rodrigo", "Beatriz", "Gustavo", "Camila", "Diego",
]
sobrenomes = [
    "Silva", "Santos", "Oliveira", "Souza", "Rodrigues", "Ferreira", "Alves",
    "Pereira", "Lima", "Gomes", "Costa", "Ribeiro", "Martins", "Carvalho",
    "Almeida", "Lopes", "Soares", "Fernandes", "Vieira", "Barbosa",
]
profissoes = [
    "Engenheiro", "Médico", "Professor", "Advogado", "Designer", "Contador",
    "Enfermeiro", "Programador", "Arquiteto", "Vendedor", "Motorista",
    "Cozinheiro", "Psicólogo", "Dentista", "Jornalista", "Farmacêutico",
    "Mecânico", "Analista de dados", "Administrador", "Fotógrafo",
]
dominios = [
    "gmail.com", "hotmail.com", "outlook.com", "yahoo.com.br", "empresa.com.br",
]

def sem_acento(texto):
    base = unicodedata.normalize("NFD", texto)
    return "".join(c for c in base if unicodedata.category(c) != "Mn").lower().replace(" ", "")

nomes_email = [sem_acento(n) for n in nomes]
sobrenomes_email = [sem_acento(s) for s in sobrenomes]

rnd = Random()
inicio = date(1950, 1, 1)
dias = (date(2010, 12, 31) - inicio).days
n_n, n_s, n_p, n_d = len(nomes), len(sobrenomes), len(profissoes), len(dominios)

with open(saida, "w", encoding="utf-8-sig", newline="") as arquivo:
    arquivo.write("nome,data_nascimento,profissao,email\n")
    buffer = []
    for i in range(1, total + 1):
        a = rnd.randrange(n_n)
        b = rnd.randrange(n_s)
        c = rnd.randrange(n_s)
        nome = f"{nomes[a]} {sobrenomes[b]} {sobrenomes[c]}"
        data = (inicio + timedelta(days=rnd.randrange(dias))).strftime("%d/%m/%Y")
        prof = profissoes[rnd.randrange(n_p)]
        email = f"{nomes_email[a]}.{sobrenomes_email[b]}{i}@{dominios[rnd.randrange(n_d)]}"
        buffer.append(f"{nome},{data},{prof},{email}\n")
        if i % 50000 == 0:
            arquivo.write("".join(buffer))
            buffer.clear()
            print(f"{i} de {total}", file=sys.stderr)
    if buffer:
        arquivo.write("".join(buffer))

print(f"Pronto: {saida} ({total} linhas)")
PY
