CREATE TABLE IF NOT EXISTS person (
    id              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    nome            TEXT NOT NULL,
    data_nascimento DATE NOT NULL,
    profissao       TEXT NOT NULL,
    email           TEXT NOT NULL UNIQUE
);
