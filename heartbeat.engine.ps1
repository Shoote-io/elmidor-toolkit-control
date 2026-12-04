# ============================================================
# ELMIDOR NEXUS - HEARTBEAT ENGINE
# Version: 1.0.0
# ============================================================

param()

$ErrorActionPreference = "Stop"

$Component = "HEARTBEAT"
$IntervalSeconds = 15

try {
    # --------------------------------------------------------
    # 1. Resolve runtime context
    # --------------------------------------------------------

    if ([string]::IsNullOrWhiteSpace($env:NEXUS_CONTEXT_PATH)) {
        throw "NEXUS_CONTEXT_PATH is missing."
    }

    if (-not (Test-Path -LiteralPath $env:NEXUS_CONTEXT_PATH -PathType Leaf)) {
        throw "Runtime context file was not found."
    }

    $Context = Get-Content `
        -LiteralPath $env:NEXUS_CONTEXT_PATH `
        -Raw |
        ConvertFrom-Json

    if ([string]::IsNullOrWhiteSpace($Context.PATHS.ROOT)) {
        throw "Runtime root is missing from context."
    }

    $RuntimeRoot = $Context.PATHS.ROOT

    # --------------------------------------------------------
    # 2. Prepare heartbeat directory
    # --------------------------------------------------------

    $HeartbeatDirectory = Join-Path `
        $RuntimeRoot `
        "RUNTIME\HEARTBEAT"

    $HeartbeatPath = Join-Path `
        $HeartbeatDirectory `
        "heartbeat.json"

    if (-not (Test-Path -LiteralPath $HeartbeatDirectory -PathType Container)) {
        New-Item `
            -Path $HeartbeatDirectory `
            -ItemType Directory `
            -Force |
            Out-Null
    }

    # --------------------------------------------------------
    # 3. Maintain heartbeat
    # --------------------------------------------------------

    while ($true) {

        $Now = [DateTime]::UtcNow

        $Heartbeat = [ordered]@{
            component       = $Component
            runtime_root    = $RuntimeRoot
            status          = "alive"
            timestamp_utc   = $Now.ToString("o")
            process_id      = $PID
            interval_seconds = $IntervalSeconds
        }

        $Json = $Heartbeat |
            ConvertTo-Json -Depth 5

        # Write to a temporary file first, then replace the
        # previous artifact to reduce the risk of partial JSON.
        $TemporaryPath = "$HeartbeatPath.tmp"

        [System.IO.File]::WriteAllText(
            $TemporaryPath,
            $Json,
            [System.Text.UTF8Encoding]::new($false)
        )

        Move-Item `
            -LiteralPath $TemporaryPath `
            -Destination $HeartbeatPath `
            -Force

        Start-Sleep -Seconds $IntervalSeconds
    }
}
catch {
    $ErrorMessage = $_.Exception.Message

    [Console]::Error.WriteLine(
        "[HEARTBEAT][FATAL] $ErrorMessage"
    )

    exit 1
}