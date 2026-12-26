$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
$version = (& (Join-Path $root '.venv\Scripts\python.exe') -c "import sys; sys.path.insert(0, r'$root\src'); import gembridge; print(gembridge.__version__)").Trim()

$iss = Join-Path $root 'scripts\GemBridgeStudio.iss'
$issText = Get-Content $iss -Raw -Encoding UTF8
$issText = [regex]::Replace($issText, '#define MyAppVersion "[^"]*"', '#define MyAppVersion "' + $version + '"')
Set-Content -Path $iss -Value $issText -Encoding UTF8

$iscc = 'D:\软件\Inno Setup 6\ISCC.exe'
if (-not (Test-Path $iscc)) { $iscc = 'C:\Program Files (x86)\Inno Setup 6\ISCC.exe' }
if (-not (Test-Path $iscc)) { throw '未找到 Inno Setup 6（ISCC.exe），请先安装 Inno Setup 6。' }

$dist = Join-Path $root 'dist'
$stage = Join-Path $dist 'stage'
if (Test-Path $stage) { Remove-Item $stage -Recurse -Force }
New-Item -ItemType Directory -Path $stage -Force | Out-Null

foreach ($name in @('src', '.venv')) {
  $src = Join-Path $root $name
  $dst = Join-Path $stage $name
  & robocopy $src $dst /E /NFL /NDL /NJH /NJS /NP | Out-Null
  if ($LASTEXITCODE -ge 8) { throw "复制 $name 失败 ($LASTEXITCODE)" }
}
foreach ($file in @('GemBridge.exe', 'README.md', 'pyproject.toml')) {
  Copy-Item (Join-Path $root $file) (Join-Path $stage $file) -Force
}

& $iscc (Join-Path $root 'scripts\GemBridgeStudio.iss') | Out-Host
if ($LASTEXITCODE -ne 0) { throw "Inno Setup 编译失败 ($LASTEXITCODE)" }

$out = Join-Path $dist ("GemBridgeStudio-Setup-$version.exe")
$hash = (Get-FileHash $out -Algorithm SHA256).Hash.ToLower()
Set-Content -Path "$out.sha256" -Value "$hash  $(Split-Path -Leaf $out)" -Encoding ASCII
Write-Host "Built $out ($([math]::Round((Get-Item $out).Length / 1MB, 1)) MB)"
Write-Host "SHA256 $hash"
