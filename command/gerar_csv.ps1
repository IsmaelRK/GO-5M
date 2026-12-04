param(
    [int]$Total = 50000,
    [string]$Saida = "data.csv"
)

$nomes = 'Ana','Maria','João','Pedro','Lucas','Julia','Carla','Rafael','Fernanda','Bruno',
         'Gabriela','Thiago','Mariana','Felipe','Larissa','Rodrigo','Beatriz','Gustavo','Camila','Diego'
$sobrenomes = 'Silva','Santos','Oliveira','Souza','Rodrigues','Ferreira','Alves','Pereira','Lima','Gomes',
              'Costa','Ribeiro','Martins','Carvalho','Almeida','Lopes','Soares','Fernandes','Vieira','Barbosa'
$profissoes = 'Engenheiro','Médico','Professor','Advogado','Designer','Contador','Enfermeiro','Programador',
              'Arquiteto','Vendedor','Motorista','Cozinheiro','Psicólogo','Dentista','Jornalista',
              'Farmacêutico','Mecânico','Analista de dados','Administrador','Fotógrafo'
$dominios = 'gmail.com','hotmail.com','outlook.com','yahoo.com.br','empresa.com.br'

# Versões sem acento para o email
function Remover-Acento([string]$t) {
    ($t.Normalize([Text.NormalizationForm]::FormD) -replace '\p{Mn}', '').ToLower() -replace '\s', ''
}
$nomesEmail = $nomes | ForEach-Object { Remover-Acento $_ }
$sobrenomesEmail = $sobrenomes | ForEach-Object { Remover-Acento $_ }

$rnd = [System.Random]::new()
$caminho = Join-Path $PWD $Saida
$sw = [System.IO.StreamWriter]::new($caminho, $false, [System.Text.UTF8Encoding]::new($true))
$sw.WriteLine('nome,data_nascimento,profissao,email')

$sb = [System.Text.StringBuilder]::new()
$inicio = [datetime]'1950-01-01'
$dias = ([datetime]'2010-12-31' - $inicio).Days
$nN = $nomes.Count; $nS = $sobrenomes.Count; $nP = $profissoes.Count; $nD = $dominios.Count

for ($i = 1; $i -le $Total; $i++) {
    $a = $rnd.Next($nN)
    $b = $rnd.Next($nS)
    $c = $rnd.Next($nS)
    $nome  = "$($nomes[$a]) $($sobrenomes[$b]) $($sobrenomes[$c])"
    $data  = $inicio.AddDays($rnd.Next($dias)).ToString('dd/MM/yyyy')
    $prof  = $profissoes[$rnd.Next($nP)]
    $email = "$($nomesEmail[$a]).$($sobrenomesEmail[$b])$i@$($dominios[$rnd.Next($nD)])"
    [void]$sb.Append($nome).Append(',').Append($data).Append(',').Append($prof).Append(',').Append($email).Append("`r`n")

    if ($i % 50000 -eq 0) {
        $sw.Write($sb.ToString())
        $sb.Clear() | Out-Null
        Write-Progress -Activity 'Gerando CSV' -Status "$i de $Total" -PercentComplete ([math]::Min(100, $i * 100 / $Total))
    }
}

$sw.Write($sb.ToString())
$sw.Close()
Write-Progress -Activity 'Gerando CSV' -Completed
Write-Host "Pronto: $caminho ($Total linhas)"
