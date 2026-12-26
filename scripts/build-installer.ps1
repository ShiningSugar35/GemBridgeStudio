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
$stage = Join-Path $dist ("stage-" + $version)
$frozenOut = Join-Path $dist ("frozen-" + $version)
$workDir = Join-Path $root ("build\pyinstaller-" + $version)

# Build self-contained frozen desktop app (PyInstaller onedir) so end users never need
# to install Python, match a Python minor version, or run pip on their machine.
# Fresh versioned dirs avoid destructive wipes of previous build caches.
& (Join-Path $root '.venv\Scripts\python.exe') -m PyInstaller --noconfirm --distpath $frozenOut --workpath $workDir (Join-Path $root 'scripts\gembridge.spec') | Out-Host
if ($LASTEXITCODE -ne 0) { throw "PyInstaller 冻结打包失败 ($LASTEXITCODE)" }

$frozenApp = Join-Path $frozenOut 'GemBridge'
if (-not (Test-Path (Join-Path $frozenApp 'GemBridge.exe'))) { throw "未找到冻结产物 GemBridge.exe" }

& robocopy $frozenApp $stage /E /NFL /NDL /NJH /NJS /NP | Out-Null
if ($LASTEXITCODE -ge 8) { throw "复制冻结产物到 stage 失败 ($LASTEXITCODE)" }

foreach ($file in @('README.md')) {
  Copy-Item (Join-Path $root $file) (Join-Path $stage $file) -Force
}

& $iscc (Join-Path $root 'scripts\GemBridgeStudio.iss') | Out-Host
if ($LASTEXITCODE -ne 0) { throw "Inno Setup 编译失败 ($LASTEXITCODE)" }

$out = Join-Path $dist ("GemBridgeStudio-Setup-$version.exe")
$hash = (Get-FileHash $out -Algorithm SHA256).Hash.ToLower()
Set-Content -Path "$out.sha256" -Value "$hash  $(Split-Path -Leaf $out)" -Encoding ASCII
Write-Host "Built $out ($([math]::Round((Get-Item $out).Length / 1MB, 1)) MB)"
Write-Host "SHA256 $hash"
