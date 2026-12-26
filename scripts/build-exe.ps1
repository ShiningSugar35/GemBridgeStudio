$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
$py = Join-Path $root '.venv\Scripts\python.exe'
if (-not (Test-Path $py)) { $py = 'python' }

$ico = Join-Path $root 'src\gembridge\ui\gembridge.ico'
& $py -c "from pathlib import Path; from gembridge.ui.tray import create_tray_icon_image; img = create_tray_icon_image(256); img.save(Path(r'$ico'), format='ICO', sizes=[(16,16),(32,32),(48,48),(64,64),(128,128),(256,256)])"

$csc = 'C:\Windows\Microsoft.NET\Framework64\v4.0.30319\csc.exe'
if (-not (Test-Path $csc)) {
  throw "未找到 Windows 内置 C# 编译器: $csc"
}
$src = Join-Path $root 'launcher\GemBridgeLauncher.cs'
$out = Join-Path $root 'GemBridge.exe'
& $csc /nologo /target:winexe /optimize+ /win32icon:"$ico" /r:System.Windows.Forms.dll /out:"$out" "$src"
if ($LASTEXITCODE -ne 0) { throw "csc 编译失败 ($LASTEXITCODE)" }
Write-Host "Built $out ($((Get-Item $out).Length) bytes)"
