$ErrorActionPreference = "Stop"

if (-not $env:RAILWAY_GATEWAY_URL) { throw "RAILWAY_GATEWAY_URL is required" }
if (-not $env:RUNNER_TOKEN) { throw "RUNNER_TOKEN is required" }
if (-not $env:LOCAL_MCP_API_KEY) { throw "LOCAL_MCP_API_KEY is required" }

# The cdxml-toolkit runtime must be installed on this Windows machine.
# It is the component that talks to ChemDraw Desktop.
$env:CHEMDRAW_MCP_HTTP_API_KEY = $env:LOCAL_MCP_API_KEY

Write-Host "Starting local ChemDraw MCP server..."
$local = Start-Process -FilePath "cdxml-mcp" -ArgumentList @(
  "--transport", "streamable-http",
  "--host", "127.0.0.1",
  "--port", "8029",
  "--allowed-host", "127.0.0.1:8029",
  "--allowed-origin", "http://127.0.0.1"
) -PassThru

Start-Sleep -Seconds 3

Write-Host "Starting Railway bridge runner..."
python "$PSScriptRoot\runner.py"

if (-not $local.HasExited) {
  Stop-Process -Id $local.Id -Force
}
