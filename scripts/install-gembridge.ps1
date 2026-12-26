param(
  [ValidateSet('antigravity', 'cursor', 'claude', 'custom')]
  [string]$Target = 'antigravity',
  [string]$ProjectDir = ''
)
$ErrorActionPreference = 'Stop'
$py = Join-Path $PSScriptRoot '..\.venv\Scripts\python.exe'
if (-not (Test-Path $py)) { $py = 'python' }
if ($ProjectDir) {
  & $py -m gembridge.cli install-agent --target $Target --project-dir $ProjectDir
} else {
  & $py -m gembridge.cli install-agent --target $Target
}
