# Gera a documentação JavaDoc do pacote CausalMulticast em docs/
# Uso:  powershell -ExecutionPolicy Bypass -File gerar-docs.ps1

$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

# Localiza o javadoc: tenta o PATH e, se falhar, procura sob Program Files\Java
$javadoc = (Get-Command javadoc -ErrorAction SilentlyContinue).Source
if (-not $javadoc) {
    $cand = Get-ChildItem "C:\Program Files\Java\*\bin\javadoc.exe" -ErrorAction SilentlyContinue |
            Select-Object -First 1
    if ($cand) { $javadoc = $cand.FullName }
}
if (-not $javadoc) {
    Write-Error "javadoc não encontrado. Instale um JDK ou ajuste o PATH."
}

Write-Host "Usando: $javadoc"
& $javadoc -d docs -encoding UTF-8 -charset UTF-8 -docencoding UTF-8 `
    -author -version -quiet -Xdoclint:all,-missing `
    -windowtitle "Middleware CausalMulticast" `
    -doctitle "Middleware CausalMulticast - Sistemas Distribuidos (ELC1018)" `
    CausalMulticast\*.java

Write-Host ""
Write-Host "Documentação gerada em: docs\index.html"
