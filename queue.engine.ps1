
# =========================================================
# KAYA NEXUS â€” QUEUE ENGINE
# DISTRIBUTED EXECUTION ORCHESTRATOR
# STABLE / NORMALIZED / SIGNAL-DRIVEN VERSION
# =========================================================

param()

$ErrorActionPreference = 'Stop'
$Utf8NoBom = New-Object System.Text.UTF8Encoding($false)
$ScriptVersion = '1.0.0'
$WorkerName    = 'queue.engine'

# =========================================================
# CONTEXT
# =========================================================

$ContextPath = $env:NEXUS_CONTEXT_PATH
if ([string]::IsNullOrWhiteSpace($ContextPath)) {
    throw "MISSING_NEXUS_CONTEXT_PATH"
}

if (!(Test-Path $ContextPath)) {
    throw "CONTEXT_NOT_FOUND"
}

$Context =
    Get-Content `
        -Raw `
        $ContextPath |
    ConvertFrom-Json

$Root =
    $Context.PATHS.ROOT

# =========================================================
# RUNTIME
# =========================================================

$RuntimeId =
    $Context.IDENTITY.RUNTIME_ID

if ([string]::IsNullOrWhiteSpace($RuntimeId)) {
    throw "MISSING_RUNTIME_ID"
}

$RuntimeSessionId =
    $Context.SESSION.INSTALLATION_ID

$RuntimeVersion =
    $Context.RUNTIME.version

$MachineId =
    $Context.IDENTITY.MACHINE_ID

$Organization =
    $Context.ORGANIZATION.name

# =========================================================
# PATHS
# =========================================================

$IngressPath =
    Join-Path $Root "RUNTIME\BUS\ingress"

$ProcessingPath =
    Join-Path $Root "RUNTIME\QUEUES\processing"

$CompletedPath =
    Join-Path $Root "RUNTIME\QUEUES\completed"

$FailedPath =
    Join-Path $Root "RUNTIME\QUEUES\failed"

$WorkerSignalsPath =
    Join-Path $Root "RUNTIME\BUS\signals"

$StateSignalsPath =
    Join-Path $Root "RUNTIME\STATE\signals"

$ContractsPath =
    Join-Path $Root "NEXUS\CONTRACTS\workers"

$LogPath =
    Join-Path $Root "RUNTIME\LOGS\queue.log"

@(
    $IngressPath, $CompletedPath, $FailedPath, $ContractsPath,
    $ProcessingPath, $WorkerSignalsPath, $StateSignalsPath,
    (Split-Path $LogPath)
) | ForEach-Object {

    New-Item `
        -ItemType Directory `
        -Path $_ `
        -Force | Out-Null
}

# =========================================================
# SINGLE INSTANCE
# =========================================================

$Mutex =
    New-Object System.Threading.Mutex(
        $false,
        "Global\KAYA_NEXUS_QUEUE"
    )

if (-not $Mutex.WaitOne(0)) {
    throw "QUEUE_ALREADY_RUNNING"
}

# =========================================================
# LOGGING
# =========================================================

$global:LogCache = @{}

function Log {

    param(
        [string]$Level,
        [string]$Operation,
        [string]$Message
    )

    $key =
        "$Level|$Operation|$Message"

    $now =
        Get-Date

    if ($global:LogCache.ContainsKey($key)) {

        $elapsed =
            ($now - $global:LogCache[$key]).TotalSeconds

        if ($elapsed -lt 20) {
            return
        }
    }

    $global:LogCache[$key] = $now

    $line =
        "[$($now.ToString("o"))]" +
        "[$Level]" +
        "[QUEUE]" +
        "[$Operation] $Message"

    Write-Host $line

    Add-Content `
        -Path $LogPath `
        -Value $line
}

# =========================================================
# HELPERS
# =========================================================

function Get-UtcTimestamp {

    return (
        [DateTimeOffset]::UtcNow.
            ToString("o")
    )
}

function New-ExecutionId {

    return [guid]::NewGuid().ToString()
}

function Safe-Value {

    param(
        $Value,
        $Fallback = $null
    )

    if ($null -eq $Value) {
        return $Fallback
    }

    return $Value
}

function Sanitize-Text {

    param(
        [string]$Text
    )

    if ([string]::IsNullOrWhiteSpace($Text)) {
        return $null
    }

    $clean =
        $Text `
            -replace '```', '' `
            -replace "`r", ' ' `
            -replace "`n", ' '

    if ($clean.Length -gt 1000) {
        $clean =
            $clean.Substring(0,1000)
    }

    return $clean.Trim()
}

# =========================================================
# NOTES
# =========================================================

function New-Note {

    param(
        [string]$Level,
        [string]$Message
    )

    return @{
        level =
            $Level

        message =
            (
                Sanitize-Text `
                    $Message
            )

        timestamp =
            Get-UtcTimestamp
    }
}

# =========================================================
# STATE HISTORY
# =========================================================

function Add-StateHistory {

    param(
        [object]$State,
        [string]$Current
    )

    if ($null -eq $State) {

        $State = @{
            current  = $null
            previous = $null
            history  = @()
        }
    }

    if ($null -eq $State.history) {
        $State.history = @()
    }

    $State.previous =
        $State.current

    $State.current =
        $Current

    $State.history += @{
        state =
            $Current

        timestamp =
            Get-UtcTimestamp
    }

    return $State
}

# =========================================================
# VALIDATION
# =========================================================

function Validate-CommandSchema {

    param(
        [object]$Command
    )

    if (
        [string]::IsNullOrWhiteSpace(
            $Command.command_id
        )
    ) {
        throw "MISSING_COMMAND_ID"
    }

    if (
        [string]::IsNullOrWhiteSpace(
            $Command.intent
        )
    ) {
        throw "MISSING_COMMAND_INTENT"
    }

    if (
        [string]::IsNullOrWhiteSpace(
            $Command.operation
        )
    ) {
        throw "MISSING_COMMAND_OPERATION"
    }

    if ($null -eq $Command.permissions) {
        throw "MISSING_COMMAND_PERMISSIONS"
    }
}

# =========================================================
# CONTRACT
# =========================================================

function Resolve-Contract {

    param(
        [string]$Intent,
        [string]$Operation
    )

    # ====================================
    # VALIDATE INPUT
    # ====================================

    if ([string]::IsNullOrWhiteSpace($Intent)) {
        throw "MISSING_COMMAND_INTENT"
    }

    if ([string]::IsNullOrWhiteSpace($Operation)) {
        throw "MISSING_COMMAND_OPERATION"
    }

    $Intent = $Intent.Trim().ToLowerInvariant()
    $Operation = $Operation.Trim().ToLowerInvariant()

    # ====================================
    # RESOLVE CONTRACT NAME
    # ====================================

    if (
        $Intent -eq "install" -and
        $Operation -eq "install"
    ) {
        $ContractName = "install.contract.json"
    }
    else {
        $ContractName = "$Intent.$Operation.contract.json"
    }

    # ====================================
    # CONTRACT ROUTE
    # ====================================

    Log `
        "INFO" `
        "COMMAND_ROUTE" `
        "Intent=$Intent Operation=$Operation"

    $ContractPath = Join-Path `
        $ContractsPath `
        $ContractName

    # A contract must be a file, not a directory.
    if (
        !(Test-Path -LiteralPath $ContractPath -PathType Leaf)
    ) {
        Log `
            "ERROR" `
            "CONTRACT_NOT_FOUND" `
            "Expected=$ContractPath"

        throw "CONTRACT_NOT_FOUND"
    }

    Log `
        "INFO" `
        "CONTRACT_FOUND" `
        $ContractPath

    # ====================================
    # LOAD CONTRACT
    # ====================================

    try {
        $Contract = Get-Content `
            -LiteralPath $ContractPath `
            -Raw `
            -Encoding UTF8 |
            ConvertFrom-Json
    }
    catch {
        Log `
            "ERROR" `
            "CONTRACT_INVALID_JSON" `
            "Path=$ContractPath Error=$($_.Exception.Message)"

        throw "CONTRACT_INVALID_JSON"
    }

    if ($null -eq $Contract) {
        throw "EMPTY_CONTRACT"
    }

    if ($null -eq $Contract.worker) {
        throw "MISSING_CONTRACT_WORKER"
    }

    # ====================================
    # RESOLVE WORKER SCRIPT
    # ====================================

    $WorkerScript = Safe-Value `
        $Contract.worker.script `
        ""

    if ([string]::IsNullOrWhiteSpace($WorkerScript)) {

        Log `
            "ERROR" `
            "INVALID_WORKER" `
            "Contract=$ContractName"

        throw "INVALID_CONTRACT_WORKER_SCRIPT"
    }

    if (
        -not [System.IO.Path]::IsPathRooted($WorkerScript)
    ) {
        $WorkerScript = Join-Path `
            $Root `
            $WorkerScript
    }

    $WorkerScript = [System.IO.Path]::GetFullPath(
        $WorkerScript
    )

    if (
        !(Test-Path -LiteralPath $WorkerScript -PathType Leaf)
    ) {
        Log `
            "ERROR" `
            "WORKER_NOT_FOUND" `
            $WorkerScript

        throw "WORKER_SCRIPT_NOT_FOUND"
    }

    $Contract.worker.script = $WorkerScript

    # ====================================
    # CONTRACT READY
    # ====================================

    Log `
        "INFO" `
        "CONTRACT_OK" `
        "$Intent.$Operation => $WorkerScript"

    return $Contract
}

# =========================================================
# PERMISSIONS
# =========================================================

function Validate-Permissions {

    param(
        [object]$Command,
        [object]$Contract
    )

    $required =
        $Command.permissions

    $allowed =
        $Contract.permissions

    foreach ($permission in @(
        "shell",
        "network",
        "filesystem",
        "elevated"
    )) {

        if (
            $required.$permission -eq $true `
            -and `
            $allowed.$permission -ne $true
        ) {

            throw (
                "$($permission.ToUpper())_PERMISSION_DENIED"
            )
        }
    }
}

# =========================================================
# EXECUTION CONTEXT
# =========================================================

function New-ExecutionContext {

    param(
        [object]$Command,
        [object]$Contract,
        [string]$ExecutionId
    )

    return @{
        execution_id =
            $ExecutionId

        runtime_id =
            $RuntimeId

        runtime_session_id =
            $RuntimeSessionId

        machine_id =
            $MachineId

        organization =
            $Organization

        worker_name =
            Safe-Value `
                $Contract.worker.name `
                "unknown-worker"

        worker_runtime =
            Safe-Value `
                $Contract.worker.runtime `
                "powershell"

        worker_script =
            $Contract.worker.script

        worker_process_id =
            $null

        worker_alive =
            $false

        started_at =
            Get-UtcTimestamp

        completed_at =
            $null

        heartbeat_at =
            $null

        progress =
            0

        retries =
            0

        status =
            "queued"
    }
}

# =========================================================
# START ENGINE
# =========================================================

function Start-Worker {

    param(
        [string]$Script,
        [string]$CommandFile,
        [string]$ExecutionId,
        [string]$Intent,
        [string]$Operation
    )

    if (!(Test-Path $Script)) {
        throw "WORKER_SCRIPT_NOT_FOUND"
    }

    Log `
        "INFO" `
        "WORKER_START" `
        "$ExecutionId = $Intent.$Operation"

    return Start-Process `
        powershell `
        -ArgumentList @(
            "-NoProfile",
            "-ExecutionPolicy", "Bypass",
            "-File", $Script,
            "-CommandFile", $CommandFile,
            "-ExecutionId", $ExecutionId
        ) `
        -PassThru
}

# =========================================================
# STATE SIGNAL
# =========================================================

function Write-StateSignal {

    param(
        [object]$Command,
        [object]$Execution,
        [object]$Contract,
        [string]$Status,
        [object]$Result = $null,
        [object]$Failure = $null,
        [array]$Notes = @()
    )

    try {

        $completedAt =
            Get-UtcTimestamp

        $started =
            [datetimeoffset]$Execution.started_at

        $completed =
            [datetimeoffset]$completedAt

        $duration =
            [math]::Round(
                (
                    $completed - $started
                ).TotalMilliseconds
            )

        if ($duration -lt 0) {
            $duration = 0
        }

        $Execution.status =
            $Status

        $Execution.completed_at =
            $completedAt

        $Execution.duration_ms =
            $duration

        $Execution.progress =
            if (
                $Status -in @(
                    "completed",
                    "failed",
                    "timeout",
                    "blocked"
                )
            ) {
                100
            }
            else {
                $Execution.progress
            }

        $updates = @{

            version =
                $script:ScriptVersion

            execution_id =
                $Execution.execution_id

            organization =
                $Organization

            status =
                $Status

            started_at =
                $Execution.started_at

            completed_at =
                if (
                    $Status -in @(
                        "completed",
                        "failed",
                        "timeout",
                        "blocked"
                    )
                ) {
                    $completedAt
                }
                else {
                    $null
                }

            failure_reason =
                Safe-Value `
                    $Failure.code

            error_message =
                (
                    Sanitize-Text `
                        $Failure.message
                )

            result =
                $Result

            execution = @{
                mode =
                    Safe-Value `
                        $Command.execution.mode `
                        "async"

                phase =
                    "queue"

                state =
                    $Status

                progress =
                    $Execution.progress

                attempts =
                    $Execution.retries

                timeout_seconds =
                    Safe-Value `
                        $Contract.worker.timeout_seconds `
                        300
            }

            telemetry = @{
                runtime_id =
                    $RuntimeId

                runtime_session_id =
                    $RuntimeSessionId

                machine_id =
                    $MachineId

                worker_id =
                    $Execution.worker_name

                worker_process_id =
                    $Execution.worker_process_id

                worker_alive =
                    $Execution.worker_alive

                started_at =
                    $Execution.started_at

                completed_at =
                    $Execution.completed_at

                heartbeat_at =
                    $Execution.heartbeat_at

                duration_ms =
                    $Execution.duration_ms
            }

            state =
                Add-StateHistory `
                    -State $Command.state `
                    -Current $Status
        }

        if ($Notes.Count -gt 0) {

            $updates.notes =
                $Notes
        }

        $payload = @{
            command_id =
                $Command.command_id

            updates =
                $updates
        }

        $signalFile =
            Join-Path `
                $StateSignalsPath `
                "$($Execution.execution_id).queue.json"

        $payload |
            ConvertTo-Json `
                -Depth 100 |
            Set-Content `
                -Encoding UTF8 `
                $signalFile

        Log `
            "INFO" `
            "STATE_SIGNAL" `
            "$($Command.command_id) => $Status"
    }
    catch {

        $message =
            Sanitize-Text `
                $_.Exception.Message

        Log `
            "ERROR" `
            "SIGNAL_WRITE_FAIL" `
            $message
    }
}

# =========================================================
# WAIT WORKER SIGNAL
# =========================================================

function Wait-WorkerSignal {

    param(
        [object]$Execution,
        [int]$TimeoutSeconds
    )

    $signalFile =
        Join-Path `
            $WorkerSignalsPath `
            "$($Execution.execution_id).worker.json"

    $elapsed = 0

    while ($elapsed -lt $TimeoutSeconds) {

        if (Test-Path $signalFile) {

            try {

                $signal =
                    Get-Content `
                        -Raw `
                        $signalFile |
                    ConvertFrom-Json

                if ($signal.heartbeat -eq $true) {

                    $Execution.heartbeat_at =
                        Get-UtcTimestamp

                    $Execution.progress =
                        Safe-Value `
                            $signal.progress `
                            $Execution.progress

                    Log `
                        "INFO" `
                        "HEARTBEAT" `
                        "$($Execution.execution_id) => $($Execution.progress)%"
                }

                if (
                    $signal.status -in @(
                        "completed",
                        "failed",
                        "blocked",
                        "timeout"
                    )
                ) {

                    Remove-Item `
                        $signalFile `
                        -Force `
                        -ErrorAction SilentlyContinue

                    return $signal
                }
            }
            catch {

                Log `
                    "WARN" `
                    "INVALID_WORKER_SIGNAL" `
                    $Execution.execution_id
            }
        }

        Start-Sleep -Seconds 2

        $elapsed += 2
    }

    return $null
}

# =========================================================
# RECOVERY
# =========================================================

function Recover-OrphanedExecutions {

    $jobs =
        Get-ChildItem `
            $ProcessingPath `
            -Filter "*.json" `
            -File `
            -ErrorAction SilentlyContinue

    foreach ($job in $jobs) {

        try {

            Move-Item `
                $job.FullName `
                (Join-Path $IngressPath $job.Name) `
                -Force

            Log `
                "WARN" `
                "ORPHAN_RECOVERED" `
                $job.Name
        }
        catch {

            $message =
                Sanitize-Text `
                    $_.Exception.Message

            Log `
                "ERROR" `
                "RECOVERY_FAIL" `
                $message
        }
    }
}

Recover-OrphanedExecutions

# =========================================================
# MAIN LOOP
# =========================================================

Log `
    "INFO" `
    "START" `
    "Queue Engine Online"

while ($true) {

    try {

        $jobs =
            Get-ChildItem `
                $IngressPath `
                -Filter "*.json" `
                -File `
                -ErrorAction SilentlyContinue

        foreach ($job in $jobs) {

            $cmd = $null
            $contract = $null
            $execution = $null
            $processingFile = $null

            try {

                $processingFile =
                    Join-Path `
                        $ProcessingPath `
                        $job.Name

                Move-Item `
                    $job.FullName `
                    $processingFile `
                    -Force

                $cmd =
                    Get-Content `
                        -Raw `
                        $processingFile |
                    ConvertFrom-Json

                Validate-CommandSchema `
                    -Command $cmd

                $contract =
                    Resolve-Contract `
                        -Intent $cmd.intent `
                        -Operation $cmd.operation

                Validate-Permissions `
                    -Command $cmd `
                    -Contract $contract

                $execution =
                    New-ExecutionContext `
                        -Command $cmd `
                        -Contract $contract `
                        -ExecutionId (
                            New-ExecutionId
                        )

                Write-StateSignal `
                    -Command $cmd `
                    -Execution $execution `
                    -Contract $contract `
                    -Status "running" `
                    -Notes @(
                        (
                            New-Note `
                                -Level "info" `
                                -Message "Worker execution started."
                        )
                    )

                $process =
                    Start-Worker `
                        -Script $contract.worker.script `
                        -CommandFile $processingFile `
                        -ExecutionId $execution.execution_id

                $execution.worker_process_id =
                    $process.Id

                $execution.worker_alive =
                    $true

                Start-Sleep -Seconds 2

                if ($process.HasExited) {
                    throw "WORKER_CRASHED"
                }

                $workerSignal =
                    Wait-WorkerSignal `
                        -Execution $execution `
                        -TimeoutSeconds (
                            Safe-Value `
                                $contract.worker.timeout_seconds `
                                300
                        )

                if ($null -eq $workerSignal) {

                    try {

                        Stop-Process `
                            -Id $process.Id `
                            -Force `
                            -ErrorAction SilentlyContinue
                    }
                    catch {}

                    $execution.worker_alive =
                        $false

                    Move-Item `
                        $processingFile `
                        (Join-Path $FailedPath $job.Name) `
                        -Force

                    Write-StateSignal `
                        -Command $cmd `
                        -Execution $execution `
                        -Contract $contract `
                        -Status "timeout" `
                        -Failure @{
                            code = "WORKER_TIMEOUT"
                            message = "Worker execution timeout."
                        }

                    continue
                }

                $execution.worker_alive =
                    $false

                if ($workerSignal.status -eq "completed") {

                    Move-Item `
                        $processingFile `
                        (Join-Path $CompletedPath $job.Name) `
                        -Force

                    Write-StateSignal `
                        -Command $cmd `
                        -Execution $execution `
                        -Contract $contract `
                        -Status "completed" `
                        -Result $workerSignal.result `
                        -Notes @(
                            (
                                New-Note `
                                    -Level "info" `
                                    -Message "Execution completed successfully."
                            )
                        )
                }
                else {

                    Move-Item `
                        $processingFile `
                        (Join-Path $FailedPath $job.Name) `
                        -Force

                    Write-StateSignal `
                        -Command $cmd `
                        -Execution $execution `
                        -Contract $contract `
                        -Status $workerSignal.status `
                        -Result $workerSignal.result `
                        -Failure @{
                            code =
                                Safe-Value `
                                    $workerSignal.error `
                                    "WORKER_FAILURE"

                            message =
                                Safe-Value `
                                    $workerSignal.reason `
                                    "Worker execution failed."
                        }
                }
            }
            catch {

                $message =
                    Sanitize-Text `
                        $_.Exception.Message

                try {

                    if ($null -ne $processingFile) {

                        Move-Item `
                            $processingFile `
                            (Join-Path $FailedPath $job.Name) `
                            -Force `
                            -ErrorAction SilentlyContinue
                    }
                }
                catch {}

                try {

                    if ($null -ne $cmd) {

                        if ($null -eq $execution) {

                            $execution = @{
                                execution_id =
                                    New-ExecutionId

                                runtime_id =
                                    $RuntimeId

                                started_at =
                                    Get-UtcTimestamp

                                worker_alive =
                                    $false

                                progress =
                                    100
                            }
                        }

                        if ($null -eq $contract) {

                            $contract = @{
                                worker = @{
                                    name =
                                        "unknown"

                                    timeout_seconds =
                                        300
                                }
                            }
                        }

                        Write-StateSignal `
                            -Command $cmd `
                            -Execution $execution `
                            -Contract $contract `
                            -Status "failed" `
                            -Failure @{
                                code =
                                    "QUEUE_INTERNAL_FAILURE"

                                message =
                                    $message
                            } `
                            -Notes @(
                                (
                                    New-Note `
                                        -Level "critical" `
                                        -Message $message
                                )
                            )
                    }
                }
                catch {}

                Log `
                    "ERROR" `
                    "JOB_ERROR" `
                    $message
            }
        }

        Start-Sleep -Seconds 2
    }
    catch {

        $message =
            Sanitize-Text `
                $_.Exception.Message

        Log `
            "ERROR" `
            "MAIN_LOOP_FAIL" `
            $message

        Start-Sleep -Seconds 5
    }
}
