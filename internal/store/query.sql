-- name: CreatePerson :execrows
INSERT INTO person (nome, data_nascimento, profissao, email)
VALUES (sqlc.arg(nome), sqlc.arg(data_nascimento), sqlc.arg(profissao), sqlc.arg(email))
ON CONFLICT (email) DO NOTHING;
