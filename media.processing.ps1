
# ============================================================
# ELMIDOR NEXUS â€” MEDIA PROCESSING
# DISTRIBUTED MASTER PERSONAL OS STANDALONE
# STABLE / SAFE / NORMALIZED VERSION
# ============================================================

[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [string]$CommandFile,

    [Parameter(Mandatory = $true)]
    [string]$ExecutionId
)

$ErrorActionPreference = 'Stop'
$Utf8NoBom = New-Object System.Text.UTF8Encoding($false)
$ScriptVersion = '1.1.0'
$WorkerName    = 'media.processing'

# ============================================================
# 2. GLOBAL CONFIGURATION
# ============================================================

$ServiceName = "media"
$StageName = "pipeline"

$PipelineTimeoutSeconds = 14400
$WorkerStallTimeoutSeconds = 600
$PollSeconds = 5
$MaxRetries = 0 # Automatic worker replays are disabled; retries require a new approved execution.
$DiscoveryBatchSize = 1

$PipelineStartedAt = Get-Date

# ============================================================
# 3. CONTEXT / ROOT RESOLUTION
# ============================================================

if ([string]::IsNullOrWhiteSpace($env:NEXUS_CONTEXT_PATH)) {
    throw "NEXUS_CONTEXT_PATH_NOT_SET"
}
$ContextPath = $env:NEXUS_CONTEXT_PATH
if (-not (Test-Path -LiteralPath $ContextPath -PathType Leaf)) {
    throw "NEXUS_CONTEXT_NOT_FOUND: $ContextPath"
}
try {
    $Context = Get-Content -LiteralPath $ContextPath -Raw -Encoding UTF8 | ConvertFrom-Json
} catch {
    throw "NEXUS_CONTEXT_INVALID: $($_.Exception.Message)"
}

$KayaRoot = $null
try { if ($null -ne $Context.PATHS -and $null -ne $Context.PATHS.ROOT) { $KayaRoot = [string]$Context.PATHS.ROOT } } catch { }
if ([string]::IsNullOrWhiteSpace([string]$KayaRoot)) { try { $KayaRoot = [string]$Context.KAYA_ROOT } catch { } }
if ([string]::IsNullOrWhiteSpace([string]$KayaRoot)) { try { $KayaRoot = [string]$Context.ROOT } catch { } }
if ([string]::IsNullOrWhiteSpace($KayaRoot)) { throw "NEXUS_ROOT_NOT_DEFINED_IN_CONTEXT" }
$KayaRoot = [System.IO.Path]::GetFullPath([Environment]::ExpandEnvironmentVariables($KayaRoot))
$PersonalOSRoot = Join-Path $KayaRoot "ENTITY\PROFILE\PERSONAL-OS"
if (-not (Test-Path -LiteralPath $PersonalOSRoot -PathType Container)) {
    throw "PERSONAL_OS_ROOT_NOT_FOUND: $PersonalOSRoot"
}

# ============================================================
# 4. DERIVED SERVICE / MEDIA PATHS
#
# These are derived from the runtime's Personal OS root.
# Nothing here assumes C:\KAYA.
# ============================================================

$MediaServiceRoot = Join-Path $PersonalOSRoot "SERVICES\media"
$MediaWorkerRoot = Join-Path $MediaServiceRoot "workers"

$MediaWorkspaceRoot = Join-Path $PersonalOSRoot "WORKSPACES\media"
$MediaInput = Join-Path $MediaWorkspaceRoot "input"
$MediaRepair = Join-Path $MediaWorkspaceRoot "repair"
$MediaSpeed = Join-Path $MediaWorkspaceRoot "speed"
$MediaCompress = Join-Path $MediaWorkspaceRoot "compress"
$MediaReview = Join-Path $MediaWorkspaceRoot "review"
$MediaOutput = Join-Path $MediaWorkspaceRoot "output"
$MediaSkip = Join-Path $MediaWorkspaceRoot "skip"

$MediaDataRoot = Join-Path $PersonalOSRoot "DATA\media"
$MediaRegistry = Join-Path $MediaDataRoot "registry"
$MediaMeta = Join-Path $MediaDataRoot "meta"
$MediaSignals = Join-Path $MediaDataRoot "signals"

# ============================================================
# 5. NEXUS RUNTIME BUS PATHS
# ============================================================

$NexusRuntimeRoot = Join-Path $KayaRoot "RUNTIME"
$NexusBusRoot = Join-Path $NexusRuntimeRoot "BUS"
$NexusSignalRoot = Join-Path $NexusBusRoot "signals"
# Shared execution telemetry contract consumed by the global NEXUS heartbeat.
# Keep this outside DATA\media so the monitor can observe every service uniformly.
$NexusExecutionRoot = Join-Path $NexusRuntimeRoot "WORKERS\executions"
$NexusExecutionPayloadPath = Join-Path $NexusExecutionRoot "live.progress.json"
$NexusLogRoot = Join-Path $NexusRuntimeRoot "LOGS"
$NexusLogFile = Join-Path $NexusLogRoot "media.processing.log"
$NexusResultRoot = Join-Path $NexusRuntimeRoot "ARTIFACTS\results"
$NexusResultArtifactPath = Join-Path $NexusResultRoot "$ExecutionId.result.json"
$NexusSignalPath = Join-Path $NexusSignalRoot "$ExecutionId.worker.json"

$script:CommandId = $null
$script:Organization = $null
$script:WorkerExecutionHistory = New-Object System.Collections.ArrayList
$script:ExecutionStartedAt = (Get-Date).ToUniversalTime().ToString("o")
$script:ExecutionCompletedAt = $null
$script:ExecutionPayloadPath = $NexusExecutionPayloadPath
$script:ExecutionProgress = 0
$script:ExecutionLifecycleStatus = "starting"
try {
    if (Test-Path -LiteralPath $CommandFile -PathType Leaf) {
        $CommandMetadata = Get-Content -LiteralPath $CommandFile -Raw -Encoding UTF8 | ConvertFrom-Json
        if ($null -ne $CommandMetadata.command_id) { $script:CommandId = [string]$CommandMetadata.command_id }
        if ($null -ne $CommandMetadata.organization) { $script:Organization = [string]$CommandMetadata.organization }
        if ($null -ne $CommandMetadata.payload) {
            if ([string]::IsNullOrWhiteSpace($script:CommandId) -and $null -ne $CommandMetadata.payload.command_id) { $script:CommandId = [string]$CommandMetadata.payload.command_id }
            if ([string]::IsNullOrWhiteSpace($script:Organization) -and $null -ne $CommandMetadata.payload.organization) { $script:Organization = [string]$CommandMetadata.payload.organization }
        }
    }
} catch {
    # Command metadata is optional telemetry; command execution remains authoritative.
}

# ============================================================
# 6. DIRECTORY INITIALIZATION
# ============================================================

$RequiredDirectories = @(
    $MediaServiceRoot, $MediaWorkerRoot, $MediaWorkspaceRoot, $MediaInput,
    $MediaRepair, $MediaSpeed, $MediaCompress, $MediaReview, $MediaOutput,
    $MediaSkip, $MediaDataRoot, $MediaRegistry, $MediaMeta, $MediaSignals,
    $NexusSignalRoot, $NexusExecutionRoot, $NexusLogRoot, $NexusResultRoot
)

foreach ($Directory in $RequiredDirectories) {

    if (-not (Test-Path -LiteralPath $Directory)) {
        New-Item `
            -ItemType Directory `
            -Path $Directory `
            -Force `
            | Out-Null
    }
}

# ============================================================
# 7. MASTER LOGGING
# ============================================================

function Write-MasterLog {
    param(
        [Parameter(Mandatory = $true)][string]$Message,
        [ValidateSet("INFO","SUCCESS","WARN","ERROR")][string]$Level = "INFO"
    )
    $Timestamp = (Get-Date).ToUniversalTime().ToString("o")
    $Line = "[$Timestamp][$Level][$WorkerName] $Message"
    Write-Host $Line
    try {
        if (Test-Path -LiteralPath $NexusLogFile -PathType Leaf) {
            if ((Get-Item -LiteralPath $NexusLogFile).Length -ge 5MB) {
                $Backup = "$NexusLogFile.1"
                if (Test-Path -LiteralPath $Backup) { Remove-Item -LiteralPath $Backup -Force }
                Move-Item -LiteralPath $NexusLogFile -Destination $Backup -Force
            }
        }
        Add-Content -LiteralPath $NexusLogFile -Value $Line -Encoding UTF8
    } catch { Write-Host "[LOG_WRITE_FAILED] $($_.Exception.Message)" }
}

function Write-MasterError {
    param([Parameter(Mandatory = $true)][string]$Message)
    Write-MasterLog -Message $Message -Level ERROR
}

# ============================================================
# 8. NEXUS MASTER SIGNAL
# ============================================================

$script:FinalSignalWritten = $false

function Publish-ExecutionPayload {
    [CmdletBinding()]
    param(
        [string]$Status = "running",
        [string]$Stage = "",
        [int]$Progress = -1,
        [hashtable]$TerminalData = @{}
    )

    # This is a best-effort heartbeat lease. It must never be able to crash
    # the business pipeline. The global NEXUS heartbeat owns supervision and
    # process-tree termination; this worker only publishes execution facts.
    $TempPath = $null
    try {
        $Now = (Get-Date).ToUniversalTime()
        $NowIso = $Now.ToString("o")
        if ($Progress -ge 0) { $script:ExecutionProgress = $Progress }

        $Children = @()
        if ($null -ne $script:WorkerExecutionHistory) {
            foreach ($Child in @($script:WorkerExecutionHistory)) {
                if ($null -eq $Child) { continue }

                $Alive = $false
                try {
                    $null = Get-Process -Id ([int]$Child.ProcessId) -ErrorAction Stop
                    $Alive = $true
                } catch { $Alive = $false }

                $CpuSeconds = 0.0
                $TreeIds = @([int]$Child.ProcessId)
                try {
                    $Snap = Get-WorkerProcessSnapshot -TargetProcessId ([int]$Child.ProcessId)
                    if ($null -ne $Snap) { $CpuSeconds = [double]$Snap.CpuSeconds }
                    $TreeIds = @(Get-ProcessTreeIds -RootPid ([int]$Child.ProcessId))
                } catch { }
                $ReportedState = [string]$Child.State
                if ($ReportedState -eq "RUNNING" -and -not $Alive) { $ReportedState = "PROCESS_EXITED" }

                $Children += [ordered]@{
                    stage = [string]$Child.Stage
                    worker = [string]$Child.Name
                    process_id = [int]$Child.ProcessId
                    process_tree_ids = @($TreeIds)
                    process_alive = $Alive
                    script_path = [string]$Child.Script
                    signal_path = [string]$Child.Signal
                    workspace = [string]$Child.Workspace
                    attempt = ([int]$Child.Retries + 1)
                    retry_count = [int]$Child.Retries
                    started_at = ([datetime]$Child.StartedAt).ToUniversalTime().ToString("o")
                    last_activity_at = ([datetime]$Child.LastActivityAt).ToUniversalTime().ToString("o")
                    last_workspace_write_at = ([datetime]$Child.LastWorkspaceWrite).ToUniversalTime().ToString("o")
                    cpu_seconds = [math]::Round($CpuSeconds, 3)
                    state = $ReportedState.ToLowerInvariant()
                    completed_at = $Child.CompletedAt
                    exit_code = $Child.ExitCode
                }
            }
        }
        $ActiveChildCount = @($Children | Where-Object { $_.state -eq "running" -and $_.process_alive }).Count
        $UniqueStages = @($Children | ForEach-Object { $_.stage } | Sort-Object -Unique)
        $TotalRetryCount = [math]::Max(0, ($Children.Count - $UniqueStages.Count))
        $RetryCountsByStage = @{}
        foreach ($KnownStage in $UniqueStages) {
            $AttemptsForStage = @($Children | Where-Object { $_.stage -eq $KnownStage }).Count
            $RetryCountsByStage[$KnownStage] = [math]::Max(0, ($AttemptsForStage - 1))
        }

        $ParentAlive = $true
        $ParentProcessId = $PID
        $ParentCpuSeconds = 0.0
        $ParentTreeIds = @($PID)
        try {
            $ParentSnapshot = Get-WorkerProcessSnapshot -TargetProcessId $PID
            if ($null -ne $ParentSnapshot) { $ParentCpuSeconds = [double]$ParentSnapshot.CpuSeconds }
            $ParentTreeIds = @(Get-ProcessTreeIds -RootPid $PID)
        } catch { }
        $Terminal = $Status -in @("completed", "failed")
        if ($Terminal -and -not $script:ExecutionCompletedAt) {
            $script:ExecutionCompletedAt = $NowIso
        }
        $Lifecycle = switch ($Status) {
            "completed" { "COMPLETED"; break }
            "failed" { "FAILED"; break }
            "running" { "RUNNING"; break }
            default { "RUNNING" }
        }
        $script:ExecutionLifecycleStatus = $Status

        $Payload = [ordered]@{
            schema_version = "1.0.0"
            payload_type = "nexus.execution.heartbeat"
            execution_id = $ExecutionId
            command_id = $script:CommandId
            organization = $script:Organization
            worker = $WorkerName
            service = $ServiceName
            owner = "media.processing"
            monitor_owner = "nexus.heartbeat"
            supervision_policy = [ordered]@{
                owner = "nexus.heartbeat"
                stale_action = "terminate_process_tree_and_mark_failed"
                heartbeat_stale_timeout_seconds = 120
                no_progress_timeout_seconds = 600
                kill_only_when_no_progress = $true
                allow_active_cpu_progress = $true
                inspect_child_processes = $true
                inspect_cpu_progress = $true
                inspect_workspace_progress = $true
                preserve_terminal_payload = $true
            }
            status = $Status
            execution_state = $Lifecycle
            terminal = $Terminal
            process_id = $ParentProcessId
            parent_process_id = $ParentProcessId
            process_tree_ids = @($ParentTreeIds)
            process_alive = $ParentAlive
            parent_cpu_seconds = [math]::Round($ParentCpuSeconds, 3)
            started_at = $script:ExecutionStartedAt
            heartbeat_at = $NowIso
            updated_at = $NowIso
            completed_at = $script:ExecutionCompletedAt
            stage = $(if ([string]::IsNullOrWhiteSpace($Stage)) { $script:CurrentStage } else { $Stage })
            progress = [int]$script:ExecutionProgress
            heartbeat_interval_seconds = $PollSeconds
            stale_after_seconds = 120
            worker_stall_timeout_seconds = $WorkerStallTimeoutSeconds
            pipeline_timeout_seconds = $PipelineTimeoutSeconds
            max_retries = $MaxRetries
            total_retry_count = [int]$TotalRetryCount
            retry_counts_by_stage = $RetryCountsByStage
            active_child_count = $ActiveChildCount
            active_workers = @($Children | Where-Object { $_.state -eq "running" -and $_.process_alive })
            worker_executions = @($Children)
            final_signal_path = $NexusSignalPath
            payload_path = $script:ExecutionPayloadPath
            failure_reason = $(if ($TerminalData.ContainsKey("failure_reason")) { $TerminalData.failure_reason } else { $null })
            error_message = $(if ($TerminalData.ContainsKey("error_message")) { $TerminalData.error_message } else { $null })
            failed_stage = $(if ($TerminalData.ContainsKey("failed_stage")) { $TerminalData.failed_stage } else { $null })
            failure_details = $(if ($TerminalData.ContainsKey("failure_details")) { $TerminalData.failure_details } else { $null })
        }

        $TempPath = "$($script:ExecutionPayloadPath).$PID.$([guid]::NewGuid().ToString('N')).tmp"
        $Json = $Payload | ConvertTo-Json -Depth 25
        Set-Content -LiteralPath $TempPath -Value $Json -Encoding UTF8
        Move-Item -LiteralPath $TempPath -Destination $script:ExecutionPayloadPath -Force
    }
    catch {
        try {
            if ($TempPath -and (Test-Path -LiteralPath $TempPath)) {
                Remove-Item -LiteralPath $TempPath -Force -ErrorAction SilentlyContinue
            }
        } catch { }
        Write-Host "[WARN] EXECUTION_PAYLOAD_PUBLISH_FAILED path=$($script:ExecutionPayloadPath) error=$($_.Exception.Message)"
    }
}

function Write-NexusSignal {
    param(
        [Parameter(Mandatory = $true)]
        [ValidateSet("running","completed","failed")]
        [string]$Status,

        [string]$Stage = "",

        [string]$ErrorMessage = "",

        [hashtable]$Data = @{}
    )

    $Signal = [ordered]@{
        timestamp    = (Get-Date).ToUniversalTime().ToString("o")
        execution_id = $ExecutionId
        worker       = $WorkerName
        status       = $Status
        stage        = $Stage
        command_id   = $script:CommandId
        organization = $script:Organization
        process_id   = $PID
        parent_process_id = $PID
        execution_payload_path = $NexusExecutionPayloadPath
        heartbeat_at = (Get-Date).ToUniversalTime().ToString("o")
        worker_processes = @($script:WorkerExecutionHistory | ForEach-Object {
            [ordered]@{
                stage = [string]$_.Stage
                worker = [string]$_.Name
                process_id = [int]$_.ProcessId
                retry_count = [int]$_.Retries
                attempt = ([int]$_.Retries + 1)
                state = [string]$_.State
                started_at = ([datetime]$_.StartedAt).ToUniversalTime().ToString("o")
                completed_at = $_.CompletedAt
                exit_code = $_.ExitCode
                script_path = [string]$_.Script
                signal_path = [string]$_.Signal
            }
        })
    }

    if (-not [string]::IsNullOrWhiteSpace($ErrorMessage)) {
        # Keep legacy `error` while exposing canonical Queue/Listener fields.
        $Signal.error = $ErrorMessage
        $Signal.error_message = $ErrorMessage
    }

    foreach ($Key in $Data.Keys) {
        $Signal[$Key] = $Data[$Key]
    }

    $Signal |
        ConvertTo-Json -Depth 20 |
        Set-Content `
            -LiteralPath $NexusSignalPath `
            -Encoding UTF8

    $PayloadProgress = -1
    if ($Data.ContainsKey("progress")) {
        try { $PayloadProgress = [int]$Data.progress } catch { }
    }
    Publish-ExecutionPayload `
        -Status $Status `
        -Stage $Stage `
        -Progress $PayloadProgress `
        -TerminalData $Data

    if ($Status -in @("completed", "failed")) {
        $script:FinalSignalWritten = $true
    }
}

# ============================================================
# 9. VIDEO FILE VALIDATION
# ============================================================

function Test-IsVideoFile {
    param(
        [Parameter(Mandatory = $true)]
        [string]$Path
    )

    if (-not (Test-Path -LiteralPath $Path -PathType Leaf)) {
        return $false
    }

    $Name = [System.IO.Path]::GetFileName($Path)

    if ($Name -match '\.recordid$') {
        return $false
    }

    if ($Name -match '\.d\.ts$') {
        return $false
    }

    if ($Name -match '\.json$') {
        return $false
    }

    $Extension = `
        [System.IO.Path]::GetExtension($Path).ToLowerInvariant()

    $VideoExtensions = @(
        ".mp4", ".m4v", ".mov", ".avi", ".mkv", ".webm", ".wmv", ".flv",
        ".mpeg", ".mpg", ".m2ts", ".mts", ".ts", ".3gp", ".3g2", ".vob", ".ogv"
    )

    return $VideoExtensions -contains $Extension
}

# ============================================================
# 10. COUNT REAL VIDEO FILES
# ============================================================

function Get-VideoFiles {
    param(
        [Parameter(Mandatory = $true)]
        [string]$Path,

        [switch]$Recurse
    )

    if (-not (Test-Path -LiteralPath $Path -PathType Container)) {
        return @()
    }

    $Files = if ($Recurse) {
        Get-ChildItem `
            -LiteralPath $Path `
            -File `
            -Recurse `
            -ErrorAction SilentlyContinue
    }
    else {
        Get-ChildItem `
            -LiteralPath $Path `
            -File `
            -ErrorAction SilentlyContinue
    }

    $Result = @()

    foreach ($File in $Files) {

        if (Test-IsVideoFile -Path $File.FullName) {
            $Result += $File
        }
    }

    return $Result
}

# ============================================================
# 11. COMMAND INPUT PATH
# ============================================================

function Get-ObjectPropertyValue {
    param(
        [AllowNull()]
        [object]$Object,

        [Parameter(Mandatory = $true)]
        [string]$Name
    )

    if ($null -eq $Object) {
        return $null
    }

    if ($Object -is [System.Collections.IDictionary]) {
        if ($Object.Contains($Name)) {
            return $Object[$Name]
        }
        return $null
    }

    $Property = $Object.PSObject.Properties[$Name]
    if ($null -ne $Property) {
        return $Property.Value
    }

    return $null
}

function Get-CommandInputPath {

    if (-not (Test-Path -LiteralPath $CommandFile -PathType Leaf)) {
        return $MediaInput
    }

    try {
        $Command = Get-Content `
            -LiteralPath $CommandFile `
            -Raw `
            -Encoding UTF8 |
            ConvertFrom-Json

        # JSON command properties are optional. Access them safely because
        # StrictMode Latest throws when a missing property is read directly.
        $DirectInputPath = Get-ObjectPropertyValue -Object $Command -Name "input_path"
        if (
            $null -ne $DirectInputPath -and
            -not [string]::IsNullOrWhiteSpace([string]$DirectInputPath)
        ) {
            return [string]$DirectInputPath
        }

        $Payload = Get-ObjectPropertyValue -Object $Command -Name "payload"
        $PayloadInputPath = Get-ObjectPropertyValue -Object $Payload -Name "input_path"
        if (
            $null -ne $PayloadInputPath -and
            -not [string]::IsNullOrWhiteSpace([string]$PayloadInputPath)
        ) {
            return [string]$PayloadInputPath
        }
    }
    catch {
        Write-MasterLog `
            -Message "COMMAND_INPUT_PATH_READ_FAILED: $($_.Exception.Message)" `
            -Level WARN
    }

    return $MediaInput
}

# ============================================================
# 12. CHILD WORKER DEFINITIONS
# ============================================================

$WorkerDefinitions = [ordered]@{

    discovery = @{
        Name = "video.discovery"
        Script = Join-Path $MediaWorkerRoot "video.discovery.ps1"
        Signal = Join-Path $MediaSignals "video_discovery.done"
        Workspace = $MediaInput
        Required = $true
    }

    analyzer = @{
        Name = "video.analyzer"
        Script = Join-Path $MediaWorkerRoot "video.analyzer.ps1"
        Signal = Join-Path $MediaSignals "video_analyzer.done"
        Workspace = $MediaInput
        Required = $true
    }

    distribution = @{
        Name = "video.distribution"
        Script = Join-Path $MediaWorkerRoot "video.distribution.ps1"
        Signal = Join-Path $MediaSignals "video_distribution.done"
        Workspace = $MediaInput
        Required = $true
    }

    compress = @{
        Name = "video.compress"
        Script = Join-Path $MediaWorkerRoot "video.compress.ps1"
        Signal = Join-Path $MediaSignals "video_compress.done"
        Workspace = $MediaCompress
        Required = $false
    }

    speed = @{
        Name = "video.speed"
        Script = Join-Path $MediaWorkerRoot "video.speed.ps1"
        Signal = Join-Path $MediaSignals "video_speed.done"
        Workspace = $MediaSpeed
        Required = $false
    }

    repair = @{
        Name = "video.repair"
        Script = Join-Path $MediaWorkerRoot "video.repair.ps1"
        Signal = Join-Path $MediaSignals "video_repair.done"
        Workspace = $MediaRepair
        Required = $false
    }

    audit = @{
        Name = "video.audit"
        Script = Join-Path $MediaWorkerRoot "video.audit.ps1"
        Signal = Join-Path $MediaSignals "video_audit.done"
        Workspace = $MediaOutput
        Required = $true
    }
}

# ============================================================
# 13. CHILD ARGUMENT BUILDER
# ============================================================

function Get-WorkerArguments {
    param(
        [Parameter(Mandatory = $true)]
        [string]$Stage
    )

    $Definition = $WorkerDefinitions[$Stage]

    $Arguments = @(
        "-NoProfile",
        "-ExecutionPolicy",
        "Bypass",
        "-File",
        $Definition.Script
    )

    # --------------------------------------------------------
    # Common Personal OS argument.
    # All current media workers understand this path.
    # --------------------------------------------------------

    $Arguments += @(
        "-PersonalOSRoot",
        $PersonalOSRoot
    )

    # --------------------------------------------------------
    # Discovery
    # --------------------------------------------------------

    if ($Stage -eq "discovery") {

        $Arguments += @(
            "-BatchSize",
            [string]$DiscoveryBatchSize
        )
    }

    # --------------------------------------------------------
    # Analyzer
    # --------------------------------------------------------

    if ($Stage -eq "analyzer") {

        $Arguments += @(
            "-InputPath",
            $MediaInput
        )
    }

    # --------------------------------------------------------
    # Distribution
    # --------------------------------------------------------

    if ($Stage -eq "distribution") {

        $Arguments += @(
            "-InputPath",
            $MediaInput
        )
    }

    return $Arguments
}

# ============================================================
# 14. PROCESS TREE
# ============================================================

function Get-ProcessTreeIds {
    param([Parameter(Mandatory=$true)][int]$RootPid)
    $all = @()
    try {
        $processes = @(Get-CimInstance Win32_Process -ErrorAction Stop)
        $all += $RootPid
        $changed = $true
        while ($changed) {
            $changed = $false
            foreach ($proc in $processes) {
                if (($all -contains [int]$proc.ParentProcessId) -and -not ($all -contains [int]$proc.ProcessId)) {
                    $all += [int]$proc.ProcessId; $changed = $true
                }
            }
        }
    } catch {
        try { $all = @($RootPid) + @(Get-Process -Id $RootPid -ErrorAction Stop | ForEach-Object { $_.Id }) } catch { $all = @($RootPid) }
    }
    return @($all | Select-Object -Unique)
}
function Get-WorkerProcessSnapshot {
    param(
        [Parameter(Mandatory = $true)]
        [int]$TargetProcessId
    )

    # Stable return contract: Test-ChildWorker reads .Exists and .CpuSeconds.
    # Never return $null; StrictMode treats a missing .Exists as fatal.
    try {
        $Process = Get-Process -Id $TargetProcessId -ErrorAction Stop

        return [pscustomobject]@{
            Exists       = $true
            ProcessId    = $TargetProcessId
            CpuSeconds   = [double]$Process.CPU
            WorkingSet64 = [long]$Process.WorkingSet64
            Responding   = [bool]$Process.Responding
        }
    }
    catch {
        return [pscustomobject]@{
            Exists       = $false
            ProcessId    = $TargetProcessId
            CpuSeconds   = 0.0
            WorkingSet64 = 0L
            Responding   = $false
            Error        = $_.Exception.Message
        }
    }
}
function Read-WorkerSignal {
    param(
        [Parameter(Mandatory = $true)]
        [string]$SignalPath
    )

    if (-not (Test-Path -LiteralPath $SignalPath -PathType Leaf)) {
        return $null
    }

    try {

        $Raw = Get-Content `
            -LiteralPath $SignalPath `
            -Raw `
            -Encoding UTF8

        if ([string]::IsNullOrWhiteSpace($Raw)) {
            return $null
        }

        $Signal = $Raw | ConvertFrom-Json

        if (-not [string]::IsNullOrWhiteSpace([string]$Signal.parent_execution_id) -and
            [string]$Signal.parent_execution_id -ne [string]$ExecutionId) {
            throw "WORKER_SIGNAL_PARENT_EXECUTION_MISMATCH: expected=$ExecutionId actual=$($Signal.parent_execution_id)"
        }

        if (-not [string]::IsNullOrWhiteSpace([string]$script:CommandId) -and
            [string]::IsNullOrWhiteSpace([string]$Signal.command_id)) {
            throw "WORKER_SIGNAL_COMMAND_ID_MISSING"
        }

        if (-not [string]::IsNullOrWhiteSpace([string]$script:CommandId) -and
            [string]$Signal.command_id -ne [string]$script:CommandId) {
            throw "WORKER_SIGNAL_COMMAND_MISMATCH: expected=$script:CommandId actual=$($Signal.command_id)"
        }

        if ([string]::IsNullOrWhiteSpace([string]$Signal.parent_execution_id)) {
            throw "WORKER_SIGNAL_PARENT_EXECUTION_ID_MISSING"
        }

        return $Signal
    }
    catch {

        Write-MasterLog `
            -Message "WORKER_SIGNAL_READ_FAILED: $SignalPath : $($_.Exception.Message)" `
            -Level WARN

        return $null
    }
}


# ============================================================
# MEDIA RESULT AGGREGATION CONTRACT
#
# Every child worker exposes its per-file facts in details.records.
# Record envelope: file/source/destination/outcome/error/record_id/
# metadata/operation. The master only selects fields for its compact
# Queue signal; the complete child signals remain in the result artifact.
# ============================================================

function Get-MediaPipelineSnapshot {
    param(
        [string]$OutcomeOverride = "",
        [string]$FailureStage = "",
        [string]$FailureMessage = ""
    )

    $StageNames = @(
        "discovery", "analyzer", "distribution",
        "compress", "speed", "repair", "audit"
    )

    $StageSignals = [ordered]@{}
    $StageSummaries = [ordered]@{}
    $StageRecords = [ordered]@{}

    # -----------------------------------------------------------------
    # 1. Read every worker signal and build compact stage summaries.
    #    The orchestrator consumes worker signals only.
    # -----------------------------------------------------------------

    foreach ($StageName in $StageNames) {

        $Definition = $WorkerDefinitions[$StageName]

        if ($null -eq $Definition) {
            $StageSummaries[$StageName] = [ordered]@{
                outcome  = "MISSING"
                processed = 0
                success   = 0
                failed    = 0
                skipped   = 0
                error     = $null
            }

            continue
        }

        $WorkerSignal = Read-WorkerSignal `
            -SignalPath ([string]$Definition.Signal)

        if ($null -eq $WorkerSignal) {

            if ($StageName -eq $FailureStage) {
                $StageOutcome = "FAILED"
                $StageError = $FailureMessage
            }
            else {
                $StageOutcome = if (
                    $StageName -in @("compress", "speed", "repair")
                ) {
                    "SKIPPED"
                }
                else {
                    "MISSING"
                }

                $StageError = $null
            }

            $StageSummaries[$StageName] = [ordered]@{
                outcome   = $StageOutcome
                processed = 0
                success   = 0
                failed    = 0
                skipped   = 0
                error     = $StageError
            }

            continue
        }

        $StageSignals[$StageName] = $WorkerSignal

        # Worker signals use details.records when wrapped by the
        # standard signal envelope. Accept top-level records as well
        # because the current worker signals already expose records
        # at the top level.
        $Details = Get-ObjectPropertyValue `
            -Object $WorkerSignal `
            -Name "details"

        $RecordsValue = $null

        if ($null -ne $Details) {
            $RecordsValue = Get-ObjectPropertyValue `
                -Object $Details `
                -Name "records"
        }

        if ($null -eq $RecordsValue) {
            $RecordsValue = Get-ObjectPropertyValue `
                -Object $WorkerSignal `
                -Name "records"
        }

        $Records = @(
            $RecordsValue |
                Where-Object { $null -ne $_ }
        )

        $StageRecords[$StageName] = $Records

        # -------------------------------------------------------------
        # Determine the first meaningful error reported by the worker.
        # -------------------------------------------------------------

        $StageError = $null

        foreach ($Record in $Records) {

            $RecordError = Get-ObjectPropertyValue `
                -Object $Record `
                -Name "error"

            if (-not [string]::IsNullOrWhiteSpace([string]$RecordError)) {
                $StageError = [string]$RecordError
                break
            }
        }

        if ([string]::IsNullOrWhiteSpace([string]$StageError)) {
            $StageError = [string](
                Get-ObjectPropertyValue `
                    -Object $WorkerSignal `
                    -Name "error_message"
            )
        }

        if ([string]::IsNullOrWhiteSpace([string]$StageError)) {
            $StageError = [string](
                Get-ObjectPropertyValue `
                    -Object $WorkerSignal `
                    -Name "error"
            )
        }

        $StageSummaries[$StageName] = [ordered]@{
            outcome = [string](
                Get-ObjectPropertyValue `
                    -Object $WorkerSignal `
                    -Name "result"
            )

            processed = [int](
                Get-ObjectPropertyValue `
                    -Object $WorkerSignal `
                    -Name "processed"
            )

            success = [int](
                Get-ObjectPropertyValue `
                    -Object $WorkerSignal `
                    -Name "success"
            )

            failed = [int](
                Get-ObjectPropertyValue `
                    -Object $WorkerSignal `
                    -Name "failed"
            )

            skipped = [int](
                Get-ObjectPropertyValue `
                    -Object $WorkerSignal `
                    -Name "skipped"
            )

            error = $StageError
        }
    }

    # -----------------------------------------------------------------
    # 2. Select the primary media record.
    #
    #    Analyzer is preferred because it normally contains the richest
    #    technical metadata. Discovery is the fallback identity source.
    # -----------------------------------------------------------------

    $PrimaryRecord = $null
    $PrimaryStage = $null

    foreach ($PreferredStage in @(
        "analyzer", "discovery",
        "compress", "speed", "repair"
    )) {

        $CandidateRecords = @(
            $StageRecords[$PreferredStage] |
                Where-Object {
                    -not [string]::IsNullOrWhiteSpace(
                        [string](
                            Get-ObjectPropertyValue `
                                -Object $_ `
                                -Name "file"
                        )
                    )
                }
        )

        if ($CandidateRecords.Count -gt 0) {
            $PrimaryRecord = $CandidateRecords[0]
            $PrimaryStage = $PreferredStage
            break
        }
    }

    # -----------------------------------------------------------------
    # 3. Build the compact media identity from the primary worker
    #    record. No external file is opened and no value is recalculated.
    # -----------------------------------------------------------------

    $Media = $null
    $OutputMedia = $null

    if ($null -ne $PrimaryRecord) {

        $PrimaryMetadata = Get-ObjectPropertyValue `
            -Object $PrimaryRecord `
            -Name "metadata"

        $MediaFileName = [string](
            Get-ObjectPropertyValue `
                -Object $PrimaryRecord `
                -Name "file"
        )

        $MediaSource = Get-ObjectPropertyValue `
            -Object $PrimaryRecord `
            -Name "source"

        $RecordId = Get-ObjectPropertyValue `
            -Object $PrimaryRecord `
            -Name "record_id"

        # -------------------------------------------------------------
        # Discovery supplies the original source and workspace path.
        # Match by record_id first, then filename.
        # -------------------------------------------------------------

        $DiscoveryRecord = $null

        $DiscoveryRecords = @($StageRecords["discovery"])

        if ($null -ne $RecordId) {

            $DiscoveryRecord = $DiscoveryRecords |
                Where-Object {
                    [string](
                        Get-ObjectPropertyValue `
                            -Object $_ `
                            -Name "record_id"
                    ) -eq [string]$RecordId
                } |
                Select-Object -First 1
        }

        if ($null -eq $DiscoveryRecord) {

            $DiscoveryRecord = $DiscoveryRecords |
                Where-Object {
                    [string](
                        Get-ObjectPropertyValue `
                            -Object $_ `
                            -Name "file"
                    ) -ieq $MediaFileName
                } |
                Select-Object -First 1
        }

        $ImportedFrom = $null
        $WorkspacePath = $null

        if ($null -ne $DiscoveryRecord) {

            $ImportedFrom = Get-ObjectPropertyValue `
                -Object $DiscoveryRecord `
                -Name "source"

            $WorkspacePath = Get-ObjectPropertyValue `
                -Object $DiscoveryRecord `
                -Name "destination"
        }

        # -------------------------------------------------------------
        # If the primary record itself has a source, preserve it.
        # -------------------------------------------------------------

        if ([string]::IsNullOrWhiteSpace([string]$MediaSource)) {
            $MediaSource = $WorkspacePath
        }

        # -------------------------------------------------------------
        # Determine format from the worker-provided filename.
        # This is not media analysis, only filename identity.
        # -------------------------------------------------------------

        $MediaExtension = [System.IO.Path]::GetExtension($MediaFileName)

        $MediaFormat = if (
            [string]::IsNullOrWhiteSpace($MediaExtension)
        ) {
            $null
        }
        else {
            $MediaExtension.TrimStart(
                [char[]]@(".")
            ).ToLowerInvariant()
        }

        # -------------------------------------------------------------
        # Build compact media result directly from Analyzer metadata.
        # -------------------------------------------------------------

        $Media = [ordered]@{
            filename          = $MediaFileName
            media_type        = "video"
            format            = $MediaFormat
            source            = $MediaSource
            imported_from     = $ImportedFrom
            workspace_path    = $WorkspacePath

            size_bytes        = Get-ObjectPropertyValue `
                -Object $PrimaryMetadata `
                -Name "size_bytes"

            size_mb           = Get-ObjectPropertyValue `
                -Object $PrimaryMetadata `
                -Name "size_mb"

            duration_seconds  = Get-ObjectPropertyValue `
                -Object $PrimaryMetadata `
                -Name "duration_seconds"

            frame_count       = Get-ObjectPropertyValue `
                -Object $PrimaryMetadata `
                -Name "frame_count"

            resolution        = Get-ObjectPropertyValue `
                -Object $PrimaryMetadata `
                -Name "resolution"

            video_codec       = Get-ObjectPropertyValue `
                -Object $PrimaryMetadata `
                -Name "video_codec"

            audio_codec       = Get-ObjectPropertyValue `
                -Object $PrimaryMetadata `
                -Name "audio_codec"

            frame_rate        = Get-ObjectPropertyValue `
                -Object $PrimaryMetadata `
                -Name "frame_rate"

            bitrate_kbps      = Get-ObjectPropertyValue `
                -Object $PrimaryMetadata `
                -Name "bitrate_kbps"

            sha256            = Get-ObjectPropertyValue `
                -Object $PrimaryMetadata `
                -Name "sha256"

            record_id         = $RecordId

            integrity_score   = Get-ObjectPropertyValue `
                -Object $PrimaryMetadata `
                -Name "integrity_score"

            decision          = Get-ObjectPropertyValue `
                -Object $PrimaryMetadata `
                -Name "decision"

            primary_stage     = $PrimaryStage

            output            = $null
        }

        # -------------------------------------------------------------
        # 4. Find a successful transformation output.
        #
        #    Only transformation stages are considered:
        #    compress, speed, repair.
        # -------------------------------------------------------------

        foreach ($OutputStage in @(
            "compress", "speed", "repair"
        )) {

            $OutputRecords = @($StageRecords[$OutputStage])

            foreach ($OutputRecord in $OutputRecords) {

                $OutputOutcome = [string](
                    Get-ObjectPropertyValue `
                        -Object $OutputRecord `
                        -Name "outcome"
                )

                if ($OutputOutcome -ne "SUCCESS") {
                    continue
                }

                $OutputMetadata = Get-ObjectPropertyValue `
                    -Object $OutputRecord `
                    -Name "metadata"

                $OutputMedia = [ordered]@{
                    stage = $OutputStage

                    destination = Get-ObjectPropertyValue `
                        -Object $OutputRecord `
                        -Name "destination"

                    size_mb = Get-ObjectPropertyValue `
                        -Object $OutputMetadata `
                        -Name "size_mb"

                    duration_seconds = Get-ObjectPropertyValue `
                        -Object $OutputMetadata `
                        -Name "duration_seconds"

                    resolution = Get-ObjectPropertyValue `
                        -Object $OutputMetadata `
                        -Name "resolution"

                    video_codec = Get-ObjectPropertyValue `
                        -Object $OutputMetadata `
                        -Name "video_codec"

                    audio_codec = Get-ObjectPropertyValue `
                        -Object $OutputMetadata `
                        -Name "audio_codec"

                    frame_rate = Get-ObjectPropertyValue `
                        -Object $OutputMetadata `
                        -Name "frame_rate"

                    bitrate_kbps = Get-ObjectPropertyValue `
                        -Object $OutputMetadata `
                        -Name "bitrate_kbps"

                    sha256 = Get-ObjectPropertyValue `
                        -Object $OutputMetadata `
                        -Name "sha256"

                    record_id = Get-ObjectPropertyValue `
                        -Object $OutputRecord `
                        -Name "record_id"
                }

                break
            }

            if ($null -ne $OutputMedia) {
                break
            }
        }

        $Media.output = $OutputMedia
    }

    # -----------------------------------------------------------------
    # 5. Determine overall pipeline outcome.
    # -----------------------------------------------------------------

    $BusinessOutcomes = @(
        $StageSummaries.Values |
            ForEach-Object {
                [string]$_.outcome
            } |
            Where-Object {
                -not [string]::IsNullOrWhiteSpace($_)
            }
    )

    $PipelineOutcome = "SUCCESS"

    $HasBusinessFailure = (
        $BusinessOutcomes -contains "FAILED" -or
        $BusinessOutcomes -contains "PARTIAL"
    )

    $HasRecordIssue = @(
        $StageSummaries.Values |
            Where-Object {
                -not [string]::IsNullOrWhiteSpace(
                    [string]$_.error
                )
            }
    ).Count -gt 0

    $HasSuccessfulWork = @(
        $StageSummaries.Values |
            Where-Object {
                [int]$_.success -gt 0
            }
    ).Count -gt 0

    if (
        ($HasBusinessFailure -or $HasRecordIssue) -and
        $HasSuccessfulWork
    ) {
        $PipelineOutcome = "PARTIAL"
    }
    elseif (
        $HasBusinessFailure -or
        $HasRecordIssue
    ) {
        $PipelineOutcome = "FAILED"
    }
    elseif (
        $BusinessOutcomes.Count -gt 0 -and
        @(
            $BusinessOutcomes |
                Where-Object {
                    $_ -ne "EMPTY" -and
                    $_ -ne "SKIPPED"
                }
        ).Count -eq 0
    ) {
        $PipelineOutcome = "EMPTY"
    }

    if (-not [string]::IsNullOrWhiteSpace($OutcomeOverride)) {
        $PipelineOutcome = $OutcomeOverride
    }

# -----------------------------------------------------------------
# 6. Build user-facing compact summary.
# Priority: outcome -> output -> source -> decision -> media facts -> failure.
# -----------------------------------------------------------------

$SummaryParts = @()

if ($Media) {

    if ($Media.output) {

        $OutputStage = [string]$Media.output.stage

        if (-not [string]::IsNullOrWhiteSpace($OutputStage)) {
            $SummaryParts += "OutputStage=$OutputStage"
        }

        $OutputDestination = [string]$Media.output.destination

        if (-not [string]::IsNullOrWhiteSpace($OutputDestination)) {
            $SummaryParts += "Output=$OutputDestination"
        }

        if ($null -ne $Media.output.size_mb) {
            $SummaryParts += "OutputSizeMB=$($Media.output.size_mb)"
        }

        if ($null -ne $Media.output.duration_seconds) {
            $SummaryParts += "OutputDurationSec=$($Media.output.duration_seconds)"
        }

        if ($null -ne $Media.output.bitrate_kbps) {
            $SummaryParts += "OutputBitrateKbps=$($Media.output.bitrate_kbps)"
        }
    }

    $ImportedFrom = [string]$Media.imported_from

    if (-not [string]::IsNullOrWhiteSpace($ImportedFrom)) {
        $SummaryParts += "From=$ImportedFrom"
    }

    $MediaDecision = [string]$Media.decision

    if (-not [string]::IsNullOrWhiteSpace($MediaDecision)) {
        $SummaryParts += "Decision=$MediaDecision"
    }

    if ($null -ne $Media.size_mb) {
        $SummaryParts += "SizeMB=$($Media.size_mb)"
    }

    if ($null -ne $Media.duration_seconds) {
        $SummaryParts += "DurationSec=$($Media.duration_seconds)"
    }

    if ($null -ne $Media.frame_count) {
        $SummaryParts += "Frames=$($Media.frame_count)"
    }

    if ($null -ne $Media.resolution) {

        $Width = Get-ObjectPropertyValue `
            -Object $Media.resolution `
            -Name "width"

        $Height = Get-ObjectPropertyValue `
            -Object $Media.resolution `
            -Name "height"

        if (
            $null -ne $Width -and
            $null -ne $Height
        ) {
            $SummaryParts += "Resolution=${Width}x${Height}"
        }
    }

    if (-not [string]::IsNullOrWhiteSpace([string]$Media.video_codec)) {
        $SummaryParts += "VideoCodec=$($Media.video_codec)"
    }

    if (-not [string]::IsNullOrWhiteSpace([string]$Media.audio_codec)) {
        $SummaryParts += "AudioCodec=$($Media.audio_codec)"
    }

    if ($null -ne $Media.frame_rate) {
        $SummaryParts += "FPS=$($Media.frame_rate)"
    }

    if ($null -ne $Media.bitrate_kbps) {
        $SummaryParts += "BitrateKbps=$($Media.bitrate_kbps)"
    }

    if ($null -ne $Media.integrity_score) {
        $SummaryParts += "Integrity=$($Media.integrity_score)"
    }
}

if (-not [string]::IsNullOrWhiteSpace([string]$FailureMessage)) {

    $FailureLabel = if (
        [string]::IsNullOrWhiteSpace([string]$FailureStage)
    ) {
        "Pipeline"
    }
    else {
        [string]$FailureStage
    }

    $SummaryParts += "${FailureLabel}Failure=$FailureMessage"
}

$SummaryText = $SummaryParts -join "; "


    # -----------------------------------------------------------------
    # 7. Compact Queue / Response result.
    #
    #    Full worker signals remain available through StageSignals for
    #    the Result Artifact. They are NOT copied into this result.
    # -----------------------------------------------------------------

    $NotificationResult = [ordered]@{
        schema_version = "1.0.0"
        record_type = "PROCESSING_RESULT"
        media = $Media
        summary = $SummaryText
    }

    return [pscustomobject]@{
        Outcome = $PipelineOutcome
        NotificationResult = $NotificationResult
        StageSignals = $StageSignals
        StageSummaries = $StageSummaries
        StageRecords = $StageRecords
    }
}

function Write-MediaResultArtifact {
    param(
        [Parameter(Mandatory = $true)][object]$Snapshot,
        [Parameter(Mandatory = $true)][string]$ArtifactPath,
        [string]$FailureReason = "",
        [string]$FailureMessage = ""
    )

    $Artifact = [ordered]@{
        schema_version = "1.0.0"
        record_type = "MEDIA_PROCESSING_ARTIFACT"
        execution_id = $ExecutionId
        command_id = $script:CommandId
        organization = $script:Organization
        worker = $WorkerName
        started_at = $script:ExecutionStartedAt
        completed_at = (Get-Date).ToUniversalTime().ToString("o")
        elapsed_seconds = [math]::Round(((Get-Date) - $PipelineStartedAt).TotalSeconds, 3)
        outcome = $Snapshot.Outcome
        failure_reason = $FailureReason
        error_message = $FailureMessage
        result = $Snapshot.NotificationResult
        stage_signals = $Snapshot.StageSignals
    }

    $TempArtifact = "$ArtifactPath.$PID.$([guid]::NewGuid().ToString('N')).tmp"
    try {
        $Artifact | ConvertTo-Json -Depth 30 | Set-Content -LiteralPath $TempArtifact -Encoding UTF8
        Move-Item -LiteralPath $TempArtifact -Destination $ArtifactPath -Force
        return $ArtifactPath
    }
    finally {
        if (Test-Path -LiteralPath $TempArtifact -PathType Leaf) {
            Remove-Item -LiteralPath $TempArtifact -Force -ErrorAction SilentlyContinue
        }
    }
}

# ============================================================
# 17. CHILD COMPLETION SEMANTICS
#
# CRITICAL:
#
# execution_state = COMPLETED
# result = FAILED
#
# is NOT a crashed worker.
# ============================================================

function Get-WorkerExecutionState {
    param(
        [AllowNull()]
        [object]$Signal
    )

    if ($null -eq $Signal) {
        return "MISSING"
    }

    if (
        $Signal -is [System.Collections.IDictionary] -and
        $Signal.Contains("execution_state")
    ) {
        $State = [string]$Signal["execution_state"]

        if (-not [string]::IsNullOrWhiteSpace($State)) {
            return $State.Trim().ToUpperInvariant()
        }
    }

    if (
        $Signal -isnot [System.Collections.IDictionary] -and
        $null -ne $Signal.PSObject.Properties["execution_state"]
    ) {
        $State = [string]$Signal.execution_state

        if (-not [string]::IsNullOrWhiteSpace($State)) {
            return $State.Trim().ToUpperInvariant()
        }
    }

    # Compatibility with legacy worker signals.
    if ($null -ne $Signal.PSObject.Properties["status"]) {
        switch ([string]$Signal.status) {
            { $_ -in @("OK", "COMPLETED", "SUCCESS") } {
                return "COMPLETED"
            }
            "FAILED" {
                return "FAILED"
            }
        }
    }

    return "UNKNOWN"
}

# ============================================================
# 18. START CHILD WORKER
# ============================================================

function Start-ChildWorker {
    param(
        [Parameter(Mandatory = $true)]
        [string]$Stage,

        [int]$Retries = 0
    )

    $Definition = $WorkerDefinitions[$Stage]

    if (-not (Test-Path -LiteralPath $Definition.Script -PathType Leaf)) {

        throw "WORKER_SCRIPT_NOT_FOUND: $($Definition.Script)"
    }

    # --------------------------------------------------------
    # Remove stale signal before launch.
    # --------------------------------------------------------

    if (Test-Path -LiteralPath $Definition.Signal -PathType Leaf) {

        Remove-Item `
            -LiteralPath $Definition.Signal `
            -Force `
            -ErrorAction SilentlyContinue
    }

    $Arguments = Get-WorkerArguments -Stage $Stage

    Write-MasterLog `
        -Message "WORKER_START stage=$Stage script=$($Definition.Script) retry=$Retries"

    $PreviousParentExecutionId = $env:NEXUS_PARENT_EXECUTION_ID
    $PreviousCommandId = $env:NEXUS_COMMAND_ID

    try {
        $env:NEXUS_PARENT_EXECUTION_ID = [string]$ExecutionId
        $env:NEXUS_COMMAND_ID = [string]$script:CommandId

        $Process = Start-Process `
            -FilePath "powershell.exe" `
            -ArgumentList $Arguments `
            -PassThru `
            -WindowStyle Hidden
    }
    finally {
        if ($null -eq $PreviousParentExecutionId) {
            Remove-Item Env:NEXUS_PARENT_EXECUTION_ID -ErrorAction SilentlyContinue
        }
        else {
            $env:NEXUS_PARENT_EXECUTION_ID = $PreviousParentExecutionId
        }

        if ($null -eq $PreviousCommandId) {
            Remove-Item Env:NEXUS_COMMAND_ID -ErrorAction SilentlyContinue
        }
        else {
            $env:NEXUS_COMMAND_ID = $PreviousCommandId
        }
    }

    if ($null -eq $Process) {
        throw "WORKER_PROCESS_START_FAILED: $Stage"
    }

    $ActiveWorkers[$Stage] = [pscustomobject]@{
        Stage = $Stage
        Name = $Definition.Name
        Script = $Definition.Script
        Signal = $Definition.Signal
        Workspace = $Definition.Workspace
        ProcessId = $Process.Id
        Process = $Process
        StartedAt = Get-Date
        LastActivityAt = Get-Date
        LastWorkspaceWrite = Get-Date
        LastCpuSeconds = 0
        Retries = $Retries
        State = "RUNNING"
        CompletedAt = $null
        ExitCode = $null
    }
    [void]$script:WorkerExecutionHistory.Add($ActiveWorkers[$Stage])

    Write-MasterLog `
        -Message "WORKER_PROCESS_REGISTERED stage=$Stage worker=$($Definition.Name) pid=$($Process.Id) retry=$Retries payload=$NexusExecutionPayloadPath"

    Publish-ExecutionPayload -Status "running" -Stage $Stage
    return $ActiveWorkers[$Stage]
}

# ============================================================
# 19. STOP CHILD WORKER
# ============================================================

function Stop-ChildWorker {
    param(
        [Parameter(Mandatory = $true)]
        $WorkerRecord
    )

    try {

        $Ids = Get-ProcessTreeIds `
            -RootPid $WorkerRecord.ProcessId

        foreach ($Id in $Ids) {

            try {

                Stop-Process `
                    -Id $Id `
                    -Force `
                    -ErrorAction SilentlyContinue
            }
            catch {
                continue
            }
        }
    }
    catch {
        Write-MasterLog `
            -Message "WORKER_STOP_WARNING stage=$($WorkerRecord.Stage) error=$($_.Exception.Message)" `
            -Level WARN
    }
    if ($WorkerRecord.State -eq "RUNNING") {
        $WorkerRecord.State = "STOPPED_BY_SUPERVISOR"
        $WorkerRecord.CompletedAt = (Get-Date).ToUniversalTime().ToString("o")
    }
    Publish-ExecutionPayload -Status "running" -Stage ([string]$WorkerRecord.Stage)
}

# ============================================================
# 20. CHILD WORKSPACE ACTIVITY
# ============================================================

function Get-WorkspaceActivity {
    param(
        [Parameter(Mandatory = $true)]
        [string]$Path
    )

    if (-not (Test-Path -LiteralPath $Path -PathType Container)) {
        return Get-Date
    }

    try {

        $Files = Get-ChildItem `
            -LiteralPath $Path `
            -File `
            -Recurse `
            -ErrorAction SilentlyContinue

        if ($Files.Count -eq 0) {
            return Get-Date
        }

        $Newest = $Files |
            Sort-Object LastWriteTimeUtc -Descending |
            Select-Object -First 1

        if ($null -eq $Newest) {
            return Get-Date
        }

        return $Newest.LastWriteTime
    }
    catch {
        return Get-Date
    }
}

# ============================================================
# 21. CHILD WATCHDOG
# ============================================================

function Test-ChildWorker {
    param(
        [Parameter(Mandatory = $true)]
        $WorkerRecord
    )

    $Signal = Read-WorkerSignal `
        -SignalPath $WorkerRecord.Signal

    $ExecutionState = Get-WorkerExecutionState `
        -Signal $Signal

    # --------------------------------------------------------
    # Signal says execution completed.
    #
    # Result may be SUCCESS, FAILED, PARTIAL, EMPTY, SKIPPED.
    # All of these are valid business outcomes.
    # --------------------------------------------------------

    if ($ExecutionState -eq "COMPLETED" -or $ExecutionState -eq "FAILED") {

        # A terminal signal is not enough: wait for the child process itself
        # to exit so the parent never reports completion while it is still alive.
        try {
            Wait-Process -Id $WorkerRecord.ProcessId -Timeout 15 -ErrorAction SilentlyContinue
        }
        catch {
        }

        $StillRunning = $false
        try {
            Get-Process -Id $WorkerRecord.ProcessId -ErrorAction Stop | Out-Null
            $StillRunning = $true
        }
        catch {
            $StillRunning = $false
        }

        if ($StillRunning) {
            return [pscustomobject]@{
                State = "RUNNING"
                Signal = $Signal
                Reason = "TERMINAL_SIGNAL_WRITTEN_PROCESS_EXIT_PENDING"
            }
        }

        if ($ExecutionState -eq "COMPLETED") {
            return [pscustomobject]@{
                State = "COMPLETED"
                Signal = $Signal
                Reason = "WORKER_EXECUTION_COMPLETED"
            }
        }

        return [pscustomobject]@{
            State = "FAILED"
            Signal = $Signal
            Reason = "WORKER_EXECUTION_FAILED"
        }
    }

    # --------------------------------------------------------
    # Check process.
    # --------------------------------------------------------

    $ProcessExists = $false

    try {

        $Process = Get-Process `
            -Id $WorkerRecord.ProcessId `
            -ErrorAction Stop

        $ProcessExists = $true
    }
    catch {
        $ProcessExists = $false
    }

    # --------------------------------------------------------
    # Process ended but no valid signal.
    # This is a worker crash / incomplete execution.
    # --------------------------------------------------------

    if (-not $ProcessExists) {

        return [pscustomobject]@{
            State = "CRASHED"
            Signal = $Signal
            Reason = "WORKER_EXITED_WITHOUT_VALID_COMPLETION_SIGNAL"
        }
    }

    # --------------------------------------------------------
    # Watchdog resource snapshot.
    # --------------------------------------------------------

    $Snapshot = Get-WorkerProcessSnapshot `
        -TargetProcessId $WorkerRecord.ProcessId

    if ($Snapshot.Exists) {

        if (
            $Snapshot.CpuSeconds -gt
            $WorkerRecord.LastCpuSeconds
        ) {
            $WorkerRecord.LastActivityAt = Get-Date
        }

        $WorkerRecord.LastCpuSeconds =
            $Snapshot.CpuSeconds
    }

    $WorkspaceWrite =
        Get-WorkspaceActivity `
            -Path $WorkerRecord.Workspace

    if ($WorkspaceWrite -gt $WorkerRecord.LastWorkspaceWrite) {

        $WorkerRecord.LastWorkspaceWrite = $WorkspaceWrite
        $WorkerRecord.LastActivityAt = Get-Date
    }

    $IdleSeconds =
        ((Get-Date) - $WorkerRecord.LastActivityAt).TotalSeconds

    if ($IdleSeconds -ge $WorkerStallTimeoutSeconds) {

        return [pscustomobject]@{
            State = "STALLED"
            Signal = $Signal
            Reason = "WORKER_STALLED"
        }
    }

    return [pscustomobject]@{
        State = "RUNNING"
        Signal = $Signal
        Reason = "WORKER_RUNNING"
    }
}

# ============================================================
# 22. WAIT FOR CHILD WORKER
# ============================================================

function Wait-ForChildWorker {
    param(
        [Parameter(Mandatory = $true)]
        [string]$Stage
    )

    while ($true) {

        $Record = $ActiveWorkers[$Stage]

        if ($null -eq $Record) {
            throw "ACTIVE_WORKER_NOT_FOUND: $Stage"
        }

        $State = Test-ChildWorker `
            -WorkerRecord $Record

        $Record.State = [string]$State.State
        if ($State.State -ne "RUNNING") {
            $Record.CompletedAt = (Get-Date).ToUniversalTime().ToString("o")
            try { $Record.ExitCode = [int]$Record.Process.ExitCode } catch { }
        }
        Publish-ExecutionPayload -Status "running" -Stage $Stage

        switch ($State.State) {

            "COMPLETED" {

                Write-MasterLog `
                    -Message "WORKER_COMPLETED stage=$Stage result=$([string]$State.Signal.result)" `
                    -Level SUCCESS

                return $State
            }

            "FAILED" {

                Write-MasterError `
                    -Message "WORKER_EXECUTION_FAILED stage=$Stage error=$([string]$State.Signal.error)"

                return $State
            }

            "CRASHED" {

                Write-MasterError `
                    -Message "WORKER_CRASHED stage=$Stage"

                return $State
            }

            "STALLED" {

                Write-MasterError `
                    -Message "WORKER_STALLED stage=$Stage"

                Stop-ChildWorker `
                    -WorkerRecord $Record

                return $State
            }
        }

        Start-Sleep -Seconds $PollSeconds
    }
}

# ============================================================
# 23. RUN SINGLE REQUIRED WORKER WITH RETRIES
# ============================================================

function Invoke-RequiredWorker {
    param(
        [Parameter(Mandatory = $true)]
        [string]$Stage
    )

    $Retries = 0

    while ($true) {

        Start-ChildWorker `
            -Stage $Stage `
            -Retries $Retries

        $Outcome =
            Wait-ForChildWorker `
                -Stage $Stage

if (
    $null -eq $Outcome -or
    $null -eq $Outcome.PSObject.Properties["State"]
) {
    throw "INVALID_WORKER_OUTCOME: stage=$Stage; missing State property"
}

        if ($Outcome.State -eq "COMPLETED") {

            return $Outcome
        }

        if ($Retries -ge $MaxRetries) {

            return $Outcome
        }

        $Retries++

        Write-MasterLog `
            -Message "WORKER_RETRY stage=$Stage retry=$Retries/$MaxRetries" `
            -Level WARN

        if ($ActiveWorkers.ContainsKey($Stage)) {

            Remove-Variable `
                -Name "UnusedVariable" `
                -ErrorAction SilentlyContinue

            $Record = $ActiveWorkers[$Stage]

            try {
                Stop-ChildWorker -WorkerRecord $Record
            }
            catch {
            }

            $ActiveWorkers.Remove($Stage)
        }
    }
}

# ============================================================
# 24. CHECK WHETHER PROCESSING STAGE HAS REAL VIDEO WORK
# ============================================================

function Test-StageHasVideo {
    param(
        [Parameter(Mandatory = $true)]
        [string]$Stage
    )

    $Definition = $WorkerDefinitions[$Stage]

    if ($null -eq $Definition) {
        return $false
    }

    $Workspace = [string]$Definition.Workspace

    if (-not (Test-Path -LiteralPath $Workspace -PathType Container)) {
        return $false
    }

    $Videos = @(Get-VideoFiles `
        -Path $Workspace `
        -Recurse)

    return ($Videos.Count -gt 0)
}

# ============================================================
# 25. RUN PROCESSING WORKERS IN PARALLEL
# ============================================================

function Run-ProcessingWorkers {

    $ProcessingStages = @("compress", "speed", "repair")
    $StagesToRun = @()

    foreach ($Stage in $ProcessingStages) {
        if (Test-StageHasVideo -Stage $Stage) {
            $StagesToRun += $Stage
        }
        else {
            Write-MasterLog -Message "PROCESSING_SKIP stage=$Stage reason=NO_VIDEO_INPUT" -Level INFO
        }
    }

    if ($StagesToRun.Count -eq 0) {
        return [pscustomobject]@{
            State = "COMPLETED"
            Result = "EMPTY"
            StageResults = @{}
            ExecutionFailures = @()
        }
    }

    $Pending = @{}
    $Retries = @{}
    $StageResults = @{}
    $ExecutionFailures = New-Object System.Collections.ArrayList

    foreach ($Stage in $StagesToRun) {
        $Retries[$Stage] = 0
        try {
            Start-ChildWorker -Stage $Stage -Retries 0
            $Pending[$Stage] = $true
        }
        catch {
            $ExecutionFailures.Add([pscustomobject]@{
                Stage = $Stage
                State = "START_FAILED"
                Error = $_.Exception.Message
                ProcessId = $null
                RetryCount = 0
                SignalPath = [string]$WorkerDefinitions[$Stage].Signal
                ScriptPath = [string]$WorkerDefinitions[$Stage].Script
                ChildSignal = $null
            }) | Out-Null
            Write-MasterError -Message "PROCESSING_WORKER_START_FAILED stage=$Stage error=$($_.Exception.Message)"
        }
    }

    # Do not return on the first failed child. Every already-started worker
    # must reach a terminal process state before the pipeline decides.
    while ($Pending.Count -gt 0) {
        $PipelineElapsed = ((Get-Date) - $PipelineStartedAt).TotalSeconds
        if ($PipelineElapsed -ge $PipelineTimeoutSeconds) {
            foreach ($Stage in @($Pending.Keys)) {
                if ($ActiveWorkers.ContainsKey($Stage)) {
                    Stop-ChildWorker -WorkerRecord $ActiveWorkers[$Stage]
                    $ExecutionFailures.Add([pscustomobject]@{
                        Stage = $Stage
                        State = "TIMEOUT"
                        Error = "PIPELINE_TIMEOUT"
                    }) | Out-Null
                    $Pending.Remove($Stage)
                }
            }
            break
        }

        foreach ($Stage in @($Pending.Keys)) {
            if (-not $ActiveWorkers.ContainsKey($Stage)) {
                $ExecutionFailures.Add([pscustomobject]@{
                    Stage = $Stage
                    State = "MISSING"
                    Error = "ACTIVE_WORKER_RECORD_MISSING"
                }) | Out-Null
                $Pending.Remove($Stage)
                continue
            }

            $Record = $ActiveWorkers[$Stage]
            $Outcome = Test-ChildWorker -WorkerRecord $Record
            $Record.State = [string]$Outcome.State

            if ($Outcome.State -eq "RUNNING") {
                Publish-ExecutionPayload -Status "running" -Stage $Stage
                continue
            }

            $Record.CompletedAt = [datetime]::UtcNow.ToString("o")
            try { $Record.ExitCode = [int]$Record.Process.ExitCode } catch { }

            if ($Outcome.State -eq "COMPLETED") {
                $BusinessResult = [string]$Outcome.Signal.result
                if ([string]::IsNullOrWhiteSpace($BusinessResult)) {
                    $BusinessResult = "UNKNOWN"
                }

                $StageResults[$Stage] = [pscustomobject]@{
                    Stage = $Stage
                    Worker = [string]$WorkerDefinitions[$Stage].Name
                    ExecutionState = "COMPLETED"
                    Result = $BusinessResult
                    ProcessId = [int]$Record.ProcessId
                    RetryCount = [int]$Retries[$Stage]
                    SignalPath = [string]$Record.Signal
                }

                $BusinessLogLevel = "WARN"
                if ($BusinessResult -eq "SUCCESS" -or $BusinessResult -eq "EMPTY") {
                    $BusinessLogLevel = "SUCCESS"
                }
                Write-MasterLog -Message "PROCESSING_WORKER_TERMINAL stage=$Stage execution_state=COMPLETED result=$BusinessResult" -Level $BusinessLogLevel
                $Pending.Remove($Stage)
                $ActiveWorkers.Remove($Stage)
                Publish-ExecutionPayload -Status "running" -Stage $Stage
                continue
            }

            $FailureMessage = if ($null -ne $Outcome.Signal -and $Outcome.Signal.error) {
                [string]$Outcome.Signal.error
            } elseif ($Outcome.Reason) {
                [string]$Outcome.Reason
            } else {
                "WORKER_EXECUTION_$($Outcome.State)"
            }

            Write-MasterError -Message "PROCESSING_WORKER_TERMINAL_FAILURE stage=$Stage state=$($Outcome.State) error=$FailureMessage"
            $ExecutionFailures.Add([pscustomobject]@{
                Stage = $Stage
                State = [string]$Outcome.State
                Error = $FailureMessage
                ProcessId = [int]$Record.ProcessId
                RetryCount = [int]$Retries[$Stage]
                SignalPath = [string]$Record.Signal
                ScriptPath = [string]$Record.Script
                ChildSignal = $Outcome.Signal
            }) | Out-Null

            # Automatic re-execution is deliberately disabled in this
            # contract. A new run must be explicitly authorized after review.
            try { Stop-ChildWorker -WorkerRecord $Record } catch { }
            $Pending.Remove($Stage)
            $ActiveWorkers.Remove($Stage)
        }

        if ($Pending.Count -gt 0) {
            Start-Sleep -Seconds $PollSeconds
        }
    }

    if ($ExecutionFailures.Count -gt 0) {
        $FirstFailure = $ExecutionFailures[0]
        return [pscustomobject]@{
            State = "FAILED"
            Result = "FAILED"
            Stage = [string]$FirstFailure.Stage
            Worker = [string]$WorkerDefinitions[[string]$FirstFailure.Stage].Name
            FailureReason = "PROCESSING_WORKER_EXECUTION_FAILED:$($FirstFailure.Stage)"
            Error = [string]$FirstFailure.Error
            ChildState = [string]$FirstFailure.State
            ProcessId = $FirstFailure.ProcessId
            RetryCount = $FirstFailure.RetryCount
            SignalPath = [string]$FirstFailure.SignalPath
            ScriptPath = [string]$FirstFailure.ScriptPath
            ChildSignal = $FirstFailure.ChildSignal
            StageResults = $StageResults
            ExecutionFailures = @($ExecutionFailures.ToArray())
        }
    }

    $BusinessResults = @($StageResults.Values | ForEach-Object { [string]$_.Result })
    $SuccessCount = @($BusinessResults | Where-Object { $_ -eq "SUCCESS" }).Count
    $EmptyCount = @($BusinessResults | Where-Object { $_ -eq "EMPTY" -or $_ -eq "SKIPPED" }).Count
    $FailedCount = @($BusinessResults | Where-Object { $_ -eq "FAILED" }).Count
    $PartialCount = @($BusinessResults | Where-Object { $_ -eq "PARTIAL" }).Count
    $UnknownCount = @($BusinessResults | Where-Object { $_ -notin @("SUCCESS", "EMPTY", "SKIPPED", "FAILED", "PARTIAL") }).Count

    if ($BusinessResults.Count -eq 0 -or ($SuccessCount -eq 0 -and $FailedCount -eq 0 -and $PartialCount -eq 0 -and $UnknownCount -eq 0)) {
        $FinalResult = "EMPTY"
    }
    elseif ($UnknownCount -gt 0 -and $SuccessCount -eq 0 -and $PartialCount -eq 0) {
        $FinalResult = "FAILED"
    }
    elseif ($FailedCount -eq 0 -and $PartialCount -eq 0 -and $UnknownCount -eq 0) {
        $FinalResult = if ($SuccessCount -eq 0) { "EMPTY" } else { "SUCCESS" }
    }
    elseif ($SuccessCount -gt 0 -or $PartialCount -gt 0) {
        $FinalResult = "PARTIAL"
    }
    else {
        $FinalResult = "FAILED"
    }

    return [pscustomobject]@{
        State = "COMPLETED"
        Result = $FinalResult
        StageResults = $StageResults
        ExecutionFailures = @()
    }
}

# ============================================================
# 26. STAGE PROGRESS
# ============================================================

function Write-StageProgress {
    param(
        [Parameter(Mandatory = $true)]
        [string]$Stage,

        [int]$Index
    )

    $Total = 5

    $Percent = [math]::Round(
        ($Index / $Total) * 100,
        0
    )

    Write-MasterLog `
        -Message "PIPELINE_STAGE stage=$Stage progress=$Percent%"

    $script:ExecutionProgress = $Percent
    $script:CurrentStage = $Stage
    Write-NexusSignal `
        -Status running `
        -Stage $Stage `
        -Data @{
            progress = $Percent
            stage_index = $Index
            stage_total = $Total
        }
}

# ============================================================
# 27. MASTER STATE
# ============================================================

$ActiveWorkers = @{}
$script:PipelineLockStream = $null
$PipelineLockPath = Join-Path $MediaMeta "media.processing.lock"

$CurrentStage = "initializing"
$FailureDetails = $null

# ============================================================
# 28. START PIPELINE
# ============================================================

try {

    # A single parent owns the fixed child signal paths and media workspaces.
    # FileShare.None makes the lock process-scoped and self-releasing on crash.
    try {
        $script:PipelineLockStream = [System.IO.File]::Open(
            $PipelineLockPath,
            [System.IO.FileMode]::OpenOrCreate,
            [System.IO.FileAccess]::ReadWrite,
            [System.IO.FileShare]::None
        )
        $script:PipelineLockStream.SetLength(0)
        $LockText = "execution_id=$ExecutionId`ncommand_id=$script:CommandId`nstarted_at=$([datetime]::UtcNow.ToString('o'))"
        $LockBytes = (New-Object System.Text.UTF8Encoding($false)).GetBytes($LockText)
        $script:PipelineLockStream.Write($LockBytes, 0, $LockBytes.Length)
        $script:PipelineLockStream.Flush()
    }
    catch {
        throw "MEDIA_PIPELINE_ALREADY_RUNNING_OR_LOCK_FAILED: $PipelineLockPath : $($_.Exception.Message)"
    }

    Write-MasterLog `
        -Message "MEDIA.PROCESSING START execution_id=$ExecutionId pid=$PID heartbeat_payload=$NexusExecutionPayloadPath" `
        -Level INFO

    Write-MasterLog `
        -Message "KAYA_ROOT=$KayaRoot"

    Write-MasterLog `
        -Message "PERSONAL_OS_ROOT=$PersonalOSRoot"

    Write-MasterLog `
        -Message "MEDIA_INPUT=$MediaInput"

    Write-MasterLog `
        -Message "MEDIA_WORKER_ROOT=$MediaWorkerRoot"

    Write-NexusSignal `
        -Status running `
        -Stage "initializing" `
        -Data @{
            execution_id = $ExecutionId
            worker = $WorkerName
        }

    # ========================================================
    # 29. INPUT PATH
    # ========================================================

    $InputPath = Get-CommandInputPath

    Write-MasterLog `
        -Message "INPUT_PATH=$InputPath"

    if (-not (Test-Path -LiteralPath $InputPath -PathType Container)) {

        New-Item `
            -ItemType Directory `
            -Path $InputPath `
            -Force `
            | Out-Null
    }

    # ========================================================
    # 30. DISCOVERY
    # ========================================================

    $CurrentStage = "discovery"

    Write-StageProgress `
        -Stage $CurrentStage `
        -Index 1

    $DiscoveryOutcome =
        Invoke-RequiredWorker `
            -Stage "discovery"

    if ($DiscoveryOutcome.State -ne "COMPLETED") {

        $ChildSignal = $DiscoveryOutcome.Signal
        $ChildError = if ($null -ne $ChildSignal -and -not [string]::IsNullOrWhiteSpace([string]$ChildSignal.error_message)) {
            [string]$ChildSignal.error_message
        } elseif ($null -ne $ChildSignal -and -not [string]::IsNullOrWhiteSpace([string]$ChildSignal.error)) {
            [string]$ChildSignal.error
        } else {
            [string]$DiscoveryOutcome.Reason
        }

        $FailureDetails = [ordered]@{
            failure_reason = "PROCESSING_WORKER_FAILED:discovery"
            failed_stage = "discovery"
            child_worker = [string]$WorkerDefinitions["discovery"].Name
            child_state = [string]$DiscoveryOutcome.State
            child_error = $ChildError
            child_signal_path = [string]$WorkerDefinitions["discovery"].Signal
            child_script_path = [string]$WorkerDefinitions["discovery"].Script
            retry_count = $MaxRetries
            parent_process_id = $PID
            execution_payload_path = $NexusExecutionPayloadPath
            child_process_id = $(if ($null -ne $AuditOutcome.PSObject.Properties["ProcessId"]) { [int]$AuditOutcome.ProcessId } else { $null })
            child_signal = $ChildSignal
        }

        throw "PROCESSING_WORKER_FAILED:discovery; state=$($DiscoveryOutcome.State); detail=$ChildError"
    }

    # ========================================================
    # 31. ANALYZER
    # ========================================================

    $CurrentStage = "analyzer"

    Write-StageProgress `
        -Stage $CurrentStage `
        -Index 2

    $AnalyzerOutcome =
        Invoke-RequiredWorker `
            -Stage "analyzer"

    if ($AnalyzerOutcome.State -ne "COMPLETED") {

        $ChildSignal = $AnalyzerOutcome.Signal
        $ChildError = if ($null -ne $ChildSignal -and -not [string]::IsNullOrWhiteSpace([string]$ChildSignal.error_message)) {
            [string]$ChildSignal.error_message
        } elseif ($null -ne $ChildSignal -and -not [string]::IsNullOrWhiteSpace([string]$ChildSignal.error)) {
            [string]$ChildSignal.error
        } else {
            [string]$AnalyzerOutcome.Reason
        }

        $FailureDetails = [ordered]@{
            failure_reason = "PROCESSING_WORKER_FAILED:analyzer"
            failed_stage = "analyzer"
            child_worker = [string]$WorkerDefinitions["analyzer"].Name
            child_state = [string]$AnalyzerOutcome.State
            child_error = $ChildError
            child_signal_path = [string]$WorkerDefinitions["analyzer"].Signal
            child_script_path = [string]$WorkerDefinitions["analyzer"].Script
            retry_count = $MaxRetries
            child_signal = $ChildSignal
        }

        throw "PROCESSING_WORKER_FAILED:analyzer; state=$($AnalyzerOutcome.State); detail=$ChildError"
    }

    # ========================================================
    # 32. DISTRIBUTION
    # ========================================================

    $CurrentStage = "distribution"

    Write-StageProgress `
        -Stage $CurrentStage `
        -Index 3

    $DistributionOutcome =
        Invoke-RequiredWorker `
            -Stage "distribution"

    if ($DistributionOutcome.State -ne "COMPLETED") {

        $ChildSignal = $DistributionOutcome.Signal
        $ChildError = if ($null -ne $ChildSignal -and -not [string]::IsNullOrWhiteSpace([string]$ChildSignal.error_message)) {
            [string]$ChildSignal.error_message
        } elseif ($null -ne $ChildSignal -and -not [string]::IsNullOrWhiteSpace([string]$ChildSignal.error)) {
            [string]$ChildSignal.error
        } else {
            [string]$DistributionOutcome.Reason
        }

        $FailureDetails = [ordered]@{
            failure_reason = "PROCESSING_WORKER_FAILED:distribution"
            failed_stage = "distribution"
            child_worker = [string]$WorkerDefinitions["distribution"].Name
            child_state = [string]$DistributionOutcome.State
            child_error = $ChildError
            child_signal_path = [string]$WorkerDefinitions["distribution"].Signal
            child_script_path = [string]$WorkerDefinitions["distribution"].Script
            retry_count = $MaxRetries
            child_signal = $ChildSignal
        }

        throw "PROCESSING_WORKER_FAILED:distribution; state=$($DistributionOutcome.State); detail=$ChildError"
    }

    # ========================================================
    # 33. PROCESSING
    # ========================================================

    $CurrentStage = "processing"

    Write-StageProgress `
        -Stage $CurrentStage `
        -Index 4

    $ProcessingOutcome =
        Run-ProcessingWorkers

    if ($ProcessingOutcome.State -ne "COMPLETED") {

        $FailureDetails = [ordered]@{
            failure_reason = if ($ProcessingOutcome.FailureReason) { [string]$ProcessingOutcome.FailureReason } else { "PROCESSING_WORKER_FAILED:$($ProcessingOutcome.Stage)" }
            failed_stage = [string]$ProcessingOutcome.Stage
            child_worker = [string]$ProcessingOutcome.Worker
            child_state = [string]$ProcessingOutcome.ChildState
            child_error = [string]$ProcessingOutcome.Error
            child_signal_path = [string]$ProcessingOutcome.SignalPath
            child_script_path = [string]$ProcessingOutcome.ScriptPath
            child_process_id = $ProcessingOutcome.ProcessId
            retry_count = $ProcessingOutcome.RetryCount
            child_signal = $ProcessingOutcome.ChildSignal
        }

        throw "$($FailureDetails.failure_reason); detail=$($FailureDetails.child_error)"
    }

    # ========================================================
    # 34. AUDIT
    # ========================================================

    $CurrentStage = "audit"

    Write-StageProgress `
        -Stage $CurrentStage `
        -Index 5

    $AuditOutcome =
        Invoke-RequiredWorker `
            -Stage "audit"

    if ($AuditOutcome.State -ne "COMPLETED") {

        $ChildSignal = $AuditOutcome.Signal
        $ChildError = if ($null -ne $ChildSignal -and -not [string]::IsNullOrWhiteSpace([string]$ChildSignal.error_message)) {
            [string]$ChildSignal.error_message
        } elseif ($null -ne $ChildSignal -and -not [string]::IsNullOrWhiteSpace([string]$ChildSignal.error)) {
            [string]$ChildSignal.error
        } else {
            [string]$AuditOutcome.Reason
        }

        $FailureDetails = [ordered]@{
            failure_reason = "PROCESSING_WORKER_FAILED:audit"
            failed_stage = "audit"
            child_worker = [string]$WorkerDefinitions["audit"].Name
            child_state = [string]$AuditOutcome.State
            child_error = $ChildError
            child_signal_path = [string]$WorkerDefinitions["audit"].Signal
            child_script_path = [string]$WorkerDefinitions["audit"].Script
            retry_count = $MaxRetries
            child_signal = $ChildSignal
        }

        throw "PROCESSING_WORKER_FAILED:audit; state=$($AuditOutcome.State); detail=$ChildError"
    }

    # ========================================================
    # 35. PIPELINE COMPLETED
    #
    # Child business result may be FAILED/PARTIAL/EMPTY.
    #
    # That does NOT make the pipeline execution failed.
    # ========================================================

    $PipelineElapsed =
        ((Get-Date) - $PipelineStartedAt).TotalSeconds

    Write-MasterLog `
        -Message "MEDIA.PROCESSING COMPLETED elapsed_seconds=$([math]::Round($PipelineElapsed,2))" `
        -Level SUCCESS

    $CurrentStage = "finalization"
    $PipelineSnapshot = Get-MediaPipelineSnapshot
    $ArtifactPath = Write-MediaResultArtifact `
        -Snapshot $PipelineSnapshot `
        -ArtifactPath $NexusResultArtifactPath

    Write-NexusSignal `
        -Status completed `
        -Stage "completed" `
        -Data @{
            execution_state = "COMPLETED"
            result = $PipelineSnapshot.NotificationResult
            result_artifact_path = $ArtifactPath
        }

    exit 0
}
catch {

    $FailureSnapshot = $null
    $ArtifactPath = $null
    $CompactFailureDetails = $null

    # ========================================================
    # 36. REAL PIPELINE FAILURE
    # ========================================================

    $ErrorMessage = $_.Exception.Message
    $FailureReason = "MEDIA_PROCESSING_FAILED:$CurrentStage"

    if ($null -ne $FailureDetails -and $FailureDetails.Contains("failure_reason")) {
        $FailureReason = [string]$FailureDetails.failure_reason
    }
    elseif ($ErrorMessage -match 'PROCESSING_WORKER_FAILED:([a-z_]+)') {
        $FailureReason = "PROCESSING_WORKER_FAILED:$($Matches[1])"
    }
    elseif ($ErrorMessage -match 'PROCESSING_WORKER_CRASHED:([a-z_]+)') {
        $FailureReason = "PROCESSING_WORKER_CRASHED:$($Matches[1])"
    }

    $FailedStage = $CurrentStage
    if ($null -ne $FailureDetails -and $FailureDetails.Contains("failed_stage")) {
        $FailedStage = [string]$FailureDetails.failed_stage
    }

    Write-MasterError `
        -Message "PIPELINE_FAILED stage=$FailedStage failure_reason=$FailureReason error=$ErrorMessage"

    # --------------------------------------------------------
    # Stop every active child.
    # --------------------------------------------------------

    foreach ($Stage in @($ActiveWorkers.Keys)) {

        try {

            Stop-ChildWorker `
                -WorkerRecord $ActiveWorkers[$Stage]
        }
        catch {
            continue
        }
    }

    # --------------------------------------------------------
    # Master runtime signal.
    # --------------------------------------------------------

    try {

        $FailureSnapshot = Get-MediaPipelineSnapshot `
            -OutcomeOverride "FAILED" `
            -FailureStage $FailedStage `
            -FailureMessage $ErrorMessage
        $ArtifactPath = $null
        try {
            $ArtifactPath = Write-MediaResultArtifact `
                -Snapshot $FailureSnapshot `
                -ArtifactPath $NexusResultArtifactPath `
                -FailureReason $FailureReason `
                -FailureMessage $ErrorMessage
        } catch {
            Write-MasterLog -Level WARN -Message "RESULT_ARTIFACT_WRITE_FAILED: $($_.Exception.Message)"
        }

        $CompactFailureDetails = [ordered]@{
            failed_stage = $FailedStage
            child_worker = if ($FailureDetails) { $FailureDetails.child_worker } else { $null }
            child_state = if ($FailureDetails) { $FailureDetails.child_state } else { $null }
            child_error = if ($FailureDetails) { $FailureDetails.child_error } else { $ErrorMessage }
            retry_count = if ($FailureDetails) { $FailureDetails.retry_count } else { $null }
        }

        Write-NexusSignal `
            -Status failed `
            -Stage $FailedStage `
            -ErrorMessage $ErrorMessage `
            -Data @{
                execution_state = "FAILED"
                result = $FailureSnapshot.NotificationResult
                result_artifact_path = $ArtifactPath
                failure_reason = $FailureReason
                error_message = $ErrorMessage
                failed_stage = $FailedStage
                failure_details = $CompactFailureDetails
                final = $true
                progress = 100
                completed_at = (Get-Date).ToUniversalTime().ToString("o")
            }
    }
    catch {
        Write-Host "Unable to write Nexus failure signal: $($_.Exception.Message)"
    }

    # Personal OS service signal is diagnostic only; NEXUS remains authoritative.
    try {
        $ServiceSignalPath = Join-Path $MediaSignals "media_processing.done"
        $ServiceSignal = [ordered]@{
            timestamp = (Get-Date).ToUniversalTime().ToString("o")
            execution_id = $ExecutionId
            command_id = $script:CommandId
            worker = $WorkerName
            service = $ServiceName
            stage = $FailedStage
            status = "failed"
            execution_state = "FAILED"
            failure_reason = $FailureReason
            error_message = $ErrorMessage
            failure_details = $CompactFailureDetails
            result_artifact_path = $ArtifactPath
            result = if ($FailureSnapshot) { $FailureSnapshot.NotificationResult } else { @{ outcome = "FAILED"; summary = $ErrorMessage } }
            final = $true
            progress = 100
        }
        $ServiceSignal | ConvertTo-Json -Depth 20 | Set-Content -LiteralPath $ServiceSignalPath -Encoding UTF8
    } catch { Write-Host "Unable to write Personal OS diagnostic signal: $($_.Exception.Message)" }

    exit 1
}
finally {

    # Parent finalization owns every child it started. Never orphan a worker
    # when a later stage or parent-level operation fails.
    if ($null -ne $ActiveWorkers) {
        foreach ($ActiveStage in @($ActiveWorkers.Keys)) {
            try {
                Stop-ChildWorker -WorkerRecord $ActiveWorkers[$ActiveStage]
            }
            catch {
                Write-Host "[WARN] CHILD_CLEANUP_FAILED stage=$ActiveStage error=$($_.Exception.Message)"
            }
        }
        $ActiveWorkers.Clear()
    }

    if ($null -ne $script:PipelineLockStream) {
        try { $script:PipelineLockStream.Dispose() } catch { }
        $script:PipelineLockStream = $null
    }

    # Lifecycle guard: never leave Queue Engine with only a running signal
    # when this parent reaches PowerShell's finally block.
    if (-not $script:FinalSignalWritten) {
        try {
            $FallbackTime = (Get-Date).ToUniversalTime().ToString("o")
            $FallbackError = "MEDIA_PROCESSING_FINAL_SIGNAL_MISSING: execution ended before a terminal signal was persisted."
            $FallbackResult = [ordered]@{
                schema_version = "1.0.0"
                record_type = "MEDIA_PROCESSING_RESULT"
                outcome = "FAILED"
                media = $null
                stages = @{}
                summary = $FallbackError
            }
            $FallbackSignal = [ordered]@{
                timestamp = $FallbackTime
                execution_id = $ExecutionId
                worker = $WorkerName
                status = "failed"
                stage = $CurrentStage
                failed_stage = $CurrentStage
                execution_state = "FAILED"
                result = $FallbackResult
                result_artifact_path = $null
                failure_reason = "MEDIA_PROCESSING_FINALIZATION_FAILED:$CurrentStage"
                error = $FallbackError
                error_message = $FallbackError
                final = $true
                progress = 100
                completed_at = $FallbackTime
            }

            $FallbackSignal |
                ConvertTo-Json -Depth 20 |
                Set-Content -LiteralPath $NexusSignalPath -Encoding UTF8

            $script:FinalSignalWritten = $true
            Publish-ExecutionPayload `
                -Status "failed" `
                -Stage $CurrentStage `
                -TerminalData @{ 
                    result = $FallbackResult
                    result_artifact_path = $null
                    failure_reason = "MEDIA_PROCESSING_FINALIZATION_FAILED:$CurrentStage"
                    error_message = $FallbackError
                    failed_stage = $CurrentStage
                }
            Write-Host "[ERROR] Fallback terminal failure signal persisted: $NexusSignalPath"
        }
        catch {
            # Last-resort diagnostic. The Queue Engine must also reconcile
            # a dead parent with no terminal signal using process telemetry.
            Write-Host "[FATAL] Unable to persist final Media Processing signal: $($_.Exception.Message)"
        }
    }
}