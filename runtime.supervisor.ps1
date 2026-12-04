
# =========================================================
# ELMIDOR NEXUS â€” SUPERVISOR ENGINE
# DISTRIBUTED RUNTIME SUPERVISOR
# STABLE / SAFE / NORMALIZED VERSION
# =========================================================

param()

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
$Utf8NoBom = New-Object System.Text.UTF8Encoding($false)
$ScriptVersion = '1.0.0'
$ScriptName    = 'runtime.supervisor'

# =========================================================
# CONTEXT
# =========================================================

$ContextPath = $env:NEXUS_CONTEXT_PATH

if (
    [string]::IsNullOrWhiteSpace($ContextPath)
) {
    throw "NEXUS_CONTEXT_PATH missing."
}

if (!(Test-Path $ContextPath)) {
    throw "Runtime context not found."
}

$Context = (
    Get-Content $ContextPath -Raw |
    ConvertFrom-Json
)

$Root = $Context.PATHS.ROOT

if (
    [string]::IsNullOrWhiteSpace($Root)
) {
    throw "Runtime root missing from context."
}

# =========================================================
# PATHS
# =========================================================

$LifecyclePath = Join-Path `
    $Root `
    "SYSTEM\CORE\lifecycle\runtime.lifecycle.json"

$LogPath = Join-Path `
    $Root `
    "RUNTIME\LOGS\supervisor.log"

# =========================================================
# LOGGING
# =========================================================

function Write-SupervisorLog {

    param(

        [string]$Level = "INFO",

        [string]$Operation = "GENERAL",

        [string]$Message
    )

    $Timestamp = (
        Get-Date
    ).ToUniversalTime().ToString("o")

    $Line = `
        "[$Timestamp][$Level][SUPERVISOR][$Operation] $Message"

    Write-Host $Line

    Add-Content `
        -Path $LogPath `
        -Value $Line
}

# =========================================================
# SINGLETON PROTECTION
# =========================================================

$SupervisorMutexName = "Global\ELMIDOR_NEXUS_RUNTIME_SUPERVISOR"

$SupervisorMutex = New-Object System.Threading.Mutex(
    $false,
    $SupervisorMutexName
)

$MutexAcquired = $false

try {
    $MutexAcquired = $SupervisorMutex.WaitOne(0)

    if (-not $MutexAcquired) {
        Write-Host "[NEXUS][SUPERVISOR] Another supervisor instance is already running."
        exit 0
    }
}
catch {
    Write-Host "[NEXUS][SUPERVISOR] Mutex acquisition failed: $($_.Exception.Message)"
    exit 1
}


# =========================================================
# LIFECYCLE UPDATE
# Compatible with Windows PowerShell 5.1
# =========================================================

function Update-Lifecycle {

    [CmdletBinding()]
    param(
        [Parameter(Mandatory = $true)]
        [ValidateNotNullOrEmpty()]
        [string]$Service,

        [Parameter(Mandatory = $true)]
        [ValidateNotNullOrEmpty()]
        [string]$State
    )

    try {

        $Now = [DateTime]::UtcNow.ToString("o")

        # -------------------------------------------------
        # Default lifecycle
        # -------------------------------------------------

        $DefaultRuntime = [ordered]@{
            state          = "online"
            supervisor     = "online"
            runtime_observer = "offline"
            listener       = "offline"
            heartbeat      = "offline"
            queue_engine   = "offline"
            update_engine  = "offline"
        }

        $Lifecycle = [PSCustomObject]@{
            runtime = [PSCustomObject]$DefaultRuntime

            lifecycle = [PSCustomObject]@{
                initialized_at      = $Now
                runtime_started_at  = $Now
                last_heartbeat      = $null
                last_recovery       = $null
                last_boot           = $Now
            }
        }

        # -------------------------------------------------
        # Load existing lifecycle without replacing defaults
        # -------------------------------------------------

        if (Test-Path -LiteralPath $LifecyclePath -PathType Leaf) {

            try {

                $ExistingRaw = Get-Content `
                    -LiteralPath $LifecyclePath `
                    -Raw `
                    -ErrorAction Stop

                if (-not [string]::IsNullOrWhiteSpace($ExistingRaw)) {

                    $Existing = $ExistingRaw |
                        ConvertFrom-Json -ErrorAction Stop

                    # Preserve existing runtime values.
                    if ($null -ne $Existing.runtime) {

                        foreach ($Property in $Existing.runtime.PSObject.Properties) {

                            $Name = $Property.Name
                            $Value = $Property.Value

                            $TargetProperty = $Lifecycle.runtime.PSObject.Properties[$Name]

                            if ($null -ne $TargetProperty) {

                                $Lifecycle.runtime.$Name = $Value
                            }
                            else {

                                $Lifecycle.runtime |
                                    Add-Member `
                                        -MemberType NoteProperty `
                                        -Name $Name `
                                        -Value $Value `
                                        -Force
                            }
                        }
                    }

                    # Preserve existing lifecycle timestamps.
                    if ($null -ne $Existing.lifecycle) {

                        foreach ($Property in $Existing.lifecycle.PSObject.Properties) {

                            $Name = $Property.Name
                            $Value = $Property.Value

                            $TargetProperty = $Lifecycle.lifecycle.PSObject.Properties[$Name]

                            if ($null -ne $TargetProperty) {

                                $Lifecycle.lifecycle.$Name = $Value
                            }
                            else {

                                $Lifecycle.lifecycle |
                                    Add-Member `
                                        -MemberType NoteProperty `
                                        -Name $Name `
                                        -Value $Value `
                                        -Force
                            }
                        }
                    }
                }
            }
            catch {

                Write-SupervisorLog `
                    -Level "ERROR" `
                    -Operation "LIFECYCLE_READ_FAILED" `
                    -Message $_.Exception.Message

                throw
            }
        }

        # -------------------------------------------------
        # Ensure requested service property exists
        # -------------------------------------------------

        $ServiceProperty = $Lifecycle.runtime.PSObject.Properties[$Service]

        if ($null -eq $ServiceProperty) {

            $Lifecycle.runtime |
                Add-Member `
                    -MemberType NoteProperty `
                    -Name $Service `
                    -Value $State `
                    -Force
        }
        else {

            $Lifecycle.runtime.$Service = $State
        }

        # -------------------------------------------------
        # Atomic lifecycle write
        # -------------------------------------------------

        $LifecycleDirectory = Split-Path `
            -Parent $LifecyclePath

        if (-not (Test-Path -LiteralPath $LifecycleDirectory)) {

            New-Item `
                -ItemType Directory `
                -Path $LifecycleDirectory `
                -Force `
                -ErrorAction Stop |
                Out-Null
        }

        $TempPath = "$LifecyclePath.$PID.tmp"

        $Json = $Lifecycle |
            ConvertTo-Json -Depth 15

        [System.IO.File]::WriteAllText(
            $TempPath,
            $Json,
            (New-Object System.Text.UTF8Encoding($false))
        )

        Move-Item `
            -LiteralPath $TempPath `
            -Destination $LifecyclePath `
            -Force `
            -ErrorAction Stop

    }
    catch {

        Write-SupervisorLog `
            -Level "ERROR" `
            -Operation "LIFECYCLE_UPDATE_FAILED" `
            -Message (
                "Service={0}; State={1}; Error={2}" -f
                $Service,
                $State,
                $_.Exception.Message
            )
    }
}


# =========================================================
# START PROCESS
# =========================================================

function Start-ServiceProcess {

    param(

        [string]$Name,

        [string]$Script
    )

    if (!(Test-Path $Script)) {

        Write-SupervisorLog `
            -Level "ERROR" `
            -Operation "SCRIPT_NOT_FOUND" `
            -Message "$Name => $Script"

        return $null
    }

    try {

        $Process = Start-Process `
            powershell `
            -ArgumentList (
                "-NoProfile " +
                "-ExecutionPolicy Bypass " +
                "-File `"$Script`""
            ) `
            -WindowStyle Hidden `
            -PassThru

Start-Sleep -Milliseconds 500

if ($Process.HasExited) {

    Write-SupervisorLog `
        -Level "ERROR" `
        -Operation "PROCESS_EXITED_ON_START" `
        -Message "$Name exited immediately with code $($Process.ExitCode)"

    return $null
}

        Write-SupervisorLog `
            -Operation "PROCESS_STARTED" `
            -Message "$Name => PID $($Process.Id)"

        Update-Lifecycle `
            -Service $Name `
            -State "online"

        return [ordered]@{

            name = $Name
            path = $Script
            process = $Process
            restarts = 0
        }
    }
    catch {

        Write-SupervisorLog `
            -Level "ERROR" `
            -Operation "PROCESS_START_FAILED" `
            -Message "$Name => $($_.Exception.Message)"

        return $null
    }
}

# =========================================================
# SERVICES
# =========================================================

$Services = @(

    @{
        name = "runtime_observer"
        path = (
            Join-Path `
                $Root `
                "SYSTEM\EXECUTION\pipelines\runtime.observer.ps1"
        )
    }

    @{
        name = "heartbeat"
        path = (
            Join-Path `
                $Root `
                "SYSTEM\EXECUTION\services\heartbeat.engine.ps1"
        )
    }

    @{
        name = "listener"
        path = (
            Join-Path `
                $Root `
                "SYSTEM\EXECUTION\operations\listener.engine.ps1"
        )
    }

    @{
        name = "queue_engine"
        path = (
            Join-Path `
                $Root `
                "SYSTEM\EXECUTION\modules\queue.engine.ps1"
        )
    }

    @{
        name = "update_engine"
        path = (
            Join-Path `
                $Root `
                "SYSTEM\EXECUTION\services\update.engine.ps1"
        )
    }
)

# =========================================================
# BOOT
# =========================================================

Write-SupervisorLog `
    -Operation "SUPERVISOR_BOOT" `
    -Message "Supervisor starting"

$Processes = @()

foreach ($Service in $Services) {

    $Started = Start-ServiceProcess `
        -Name $Service.name `
        -Script $Service.path

    if ($Started) {
        $Processes += $Started
    }
}

# =========================================================
# SHUTDOWN CLEANUP
# =========================================================

Register-EngineEvent PowerShell.Exiting -Action {

    try {
        if ($SupervisorMutex -and $MutexAcquired) {
            $SupervisorMutex.ReleaseMutex()
            $SupervisorMutex.Dispose()
        }
    }
    catch {}
} | Out-Null

# =========================================================
# LOOP
# =========================================================

while ($true) {

    foreach ($Entry in $Processes) {

        try {

            if ($Entry.process.HasExited) {

                Write-SupervisorLog `
                    -Level "WARNING" `
                    -Operation "PROCESS_EXITED" `
                    -Message "$($Entry.name) stopped"

                Update-Lifecycle `
                    -Service $Entry.name `
                    -State "offline"

                Start-Sleep -Seconds 2

                $Restarted = Start-ServiceProcess `
                    -Name $Entry.name `
                    -Script $Entry.path

                if ($Restarted) {

                    $Entry.process = `
                        $Restarted.process

                    $Entry.restarts++

                    Write-SupervisorLog `
                        -Operation "PROCESS_RESTARTED" `
                        -Message (
                            "$($Entry.name) => restart $($Entry.restarts)"
                        )
                }
            }
        }
        catch {

            Write-SupervisorLog `
                -Level "ERROR" `
                -Operation "SUPERVISION_ERROR" `
                -Message (
                    "$($Entry.name) => $($_.Exception.Message)"
                )
        }
    }

    Start-Sleep -Seconds 5
}
