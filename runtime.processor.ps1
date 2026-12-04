<#
KAYA / NEXUS - Runtime Observation Processor

ROLE
- Reads runtime.observations.jsonl only.
- Does NOT inspect log/file contents for meaning.
- Does NOT decide notification outcomes.
- Does NOT perform Response Triage. It only starts the standalone Triage worker when pending work exists.
- Filters malformed, self-generated, duplicate and low-value routine observations.
- Classifies surviving observations into GENERAL or PENDING_MESSAGE.
- Keeps PENDING_MESSAGE as the hand-off queue for Response Triage.
- Runs one processing pass by default; -Continuous keeps it alive for polling.
#>

[CmdletBinding()]
param(
    [switch]$Once,
    [switch]$Continuous,
    [string]$ContextPath = $env:NEXUS_CONTEXT_PATH,
    [int]$PollSeconds = 3
)

# Processor is normally a short-lived worker launched by Observer.
# Continuous polling is explicit, not the default. -Once is retained for
# compatibility with callers that already pass it.
$RunOnce = (-not $Continuous) -or $Once

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
$Utf8NoBom = New-Object System.Text.UTF8Encoding($false)
$ScriptVersion = '1.0.0'
$ScriptName    = 'runtime.processor'

function Get-Prop([object]$Object, [string[]]$Names) {
    foreach ($name in $Names) {
        if ($null -ne $Object -and $null -ne $Object.PSObject.Properties[$name]) {
            $value = $Object.PSObject.Properties[$name].Value
            if ($null -ne $value -and -not [string]::IsNullOrWhiteSpace([string]$value)) {
                return [string]$value
            }
        }
    }
    return $null
}

function Resolve-ContextPath([string]$Value, [string]$Root, [string]$ContextDirectory) {
    if ([string]::IsNullOrWhiteSpace($Value)) { return $null }
    $expanded = [Environment]::ExpandEnvironmentVariables($Value)
    if ([System.IO.Path]::IsPathRooted($expanded)) {
        return [System.IO.Path]::GetFullPath($expanded)
    }
    if (-not [string]::IsNullOrWhiteSpace($Root)) {
        return [System.IO.Path]::GetFullPath((Join-Path $Root $expanded))
    }
    return [System.IO.Path]::GetFullPath((Join-Path $ContextDirectory $expanded))
}

if ([string]::IsNullOrWhiteSpace($ContextPath)) {
    throw 'NEXUS_CONTEXT_PATH is empty. The processor requires a NEXUS context JSON path.'
}

$ContextPath = [System.IO.Path]::GetFullPath([Environment]::ExpandEnvironmentVariables($ContextPath))
if (-not (Test-Path -LiteralPath $ContextPath -PathType Leaf)) {
    throw "NEXUS_CONTEXT_PATH does not point to an existing file: $ContextPath"
}

$contextDirectory = Split-Path -Parent $ContextPath
try { $ctx = Get-Content -LiteralPath $ContextPath -Raw | ConvertFrom-Json }
catch { throw "NEXUS context JSON is invalid: $($_.Exception.Message)" }

$paths = $ctx.PATHS
if ($null -eq $paths) { throw 'NEXUS context is missing PATHS.' }

$rootValue = Get-Prop $paths @('ROOT','RUNTIME_ROOT','NEXUS_ROOT')
if ([string]::IsNullOrWhiteSpace($rootValue)) { throw 'NEXUS context PATHS.ROOT is required.' }
$root = Resolve-ContextPath $rootValue '' $contextDirectory
 
$journalValue = Get-Prop $paths @('OBSERVATION_JOURNAL','RUNTIME_OBSERVATIONS_JOURNAL','JOURNAL')
if ([string]::IsNullOrWhiteSpace($journalValue)) {
    $eventsValue = Get-Prop $paths @('EVENTS','EVENTS_ROOT','SCHEMA_EVENTS')
    if ([string]::IsNullOrWhiteSpace($eventsValue)) { $eventsValue = 'NEXUS\SCHEMAS\events' }
    $journalValue = Join-Path $eventsValue 'runtime.observations.jsonl'
}
$journal = Resolve-ContextPath $journalValue $root $contextDirectory

$candidate = Get-Prop $paths @(
    'DATA_EVIDENCE_WORKER',
    'DATA_EVIDENCE_SCRIPT',
    'EVIDENCE_WORKER',
    'EVIDENCE_SCRIPT'
)

if ([string]::IsNullOrWhiteSpace($candidate)) {
    $candidate = 'SYSTEM\RESPONSE\engine'
}

$resolved = Resolve-ContextPath `
    $candidate `
    $root `
    $contextDirectory


   
$dataValue = Get-Prop $paths @('OBSERVATION_DATA','OBSERVATION_OUTPUT','OBSERVATION_INTELLIGENCE')
if ([string]::IsNullOrWhiteSpace($dataValue)) { $dataValue = 'NEXUS\DATA\observation-intelligence' }
$dataRoot = Resolve-ContextPath $dataValue $root $contextDirectory

$logValue = Get-Prop $paths @('OBSERVATION_LOGS','SERVICE_LOGS','LOGS','LOGS_ROOT')
if ([string]::IsNullOrWhiteSpace($logValue)) { $logValue = 'RUNTIME\LOGS' }
$logDir = Resolve-ContextPath $logValue $root $contextDirectory

$null = New-Item -ItemType Directory -Path $dataRoot -Force
$null = New-Item -ItemType Directory -Path $logDir -Force

$LogPath = Join-Path $logDir 'runtime.processor.log'
$statePath = Join-Path $dataRoot 'processor.state.json'
$generalTable = Join-Path $dataRoot 'general-observations.jsonl'
$messagePendingTable = Join-Path $dataRoot 'message-pending.jsonl'
$dedupeTable = Join-Path $dataRoot 'dedupe-index.jsonl'
$lockPath = Join-Path $dataRoot 'runtime.processor.lock'
$workerPath = Join-Path $resolved 'data.evidence.py'

$lockStream = $null
try {
    try {
        $lockStream = [System.IO.File]::Open(
            $lockPath,
            [System.IO.FileMode]::OpenOrCreate,
            [System.IO.FileAccess]::ReadWrite,
            [System.IO.FileShare]::None
        )
    }
    catch [System.IO.IOException] {
        Log 'INFO PROCESSOR_ALREADY_RUNNING'
        exit 0
    }

function Write-JsonLine([string]$Path, [object]$Value) {
    $json = ConvertTo-Json -InputObject $Value -Depth 16 -Compress
    [System.IO.File]::AppendAllText($Path, $json + [Environment]::NewLine, $Utf8NoBom)
}

function Write-StateAtomic([string]$Path, [object]$Value) {
    $temporary = $Path + '.' + [guid]::NewGuid().ToString('N') + '.tmp'
    try {
        $json = ConvertTo-Json -InputObject $Value -Depth 16
        [System.IO.File]::WriteAllText($temporary, $json, $Utf8NoBom)
        if (Test-Path -LiteralPath $Path -PathType Leaf) {
            try { [System.IO.File]::Replace($temporary, $Path, $null) }
            catch {
                [System.IO.File]::Copy($temporary, $Path, $true)
                Remove-Item -LiteralPath $temporary -Force -ErrorAction SilentlyContinue
            }
        }
        else {
            [System.IO.File]::Move($temporary, $Path)
        }
    }
    finally {
        if (Test-Path -LiteralPath $temporary) {
            Remove-Item -LiteralPath $temporary -Force -ErrorAction SilentlyContinue
        }
    }
}

function Get-Sha256([string]$Value) {
    $sha = [System.Security.Cryptography.SHA256]::Create()
    try {
        $bytes = [System.Text.Encoding]::UTF8.GetBytes($Value)
        return ([BitConverter]::ToString($sha.ComputeHash($bytes))).Replace('-', '').ToLowerInvariant()
    }
    finally { $sha.Dispose() }
}

function Log([string]$Message) {
    $stamp = [DateTime]::UtcNow.ToString('o')
    [System.IO.File]::AppendAllText($LogPath, "[$stamp] $Message`r`n", $script:Utf8NoBom)
}

function Get-EventValue([object]$Event, [string]$Name, [string]$Default = '') {
    if ($null -ne $Event -and $null -ne $Event.PSObject.Properties[$Name]) {
        $value = $Event.PSObject.Properties[$Name].Value
        if ($null -ne $value) { return [string]$value }
    }
    return $Default
}

function Get-BehaviorValue([object]$Event, [string]$Name, [object]$Default = $null) {
    # 'behavior' is optional in the Observer contract. FILE_CREATED and
    # FILE_DELETED_OR_MOVED observations commonly omit it. Under
    # Set-StrictMode -Version Latest, direct access to a missing property
    # throws, so resolve both levels through PSObject.Properties.
    if ($null -eq $Event) { return $Default }

    $behaviorProperty = $Event.PSObject.Properties['behavior']
    if ($null -eq $behaviorProperty -or $null -eq $behaviorProperty.Value) {
        return $Default
    }

    $valueProperty = $behaviorProperty.Value.PSObject.Properties[$Name]
    if ($null -ne $valueProperty -and $null -ne $valueProperty.Value) {
        return $valueProperty.Value
    }

    return $Default
}

function Get-EventFingerprint([object]$Event) {
    $eventId = Get-EventValue $Event 'event_id'
    $observedAt = Get-EventValue $Event 'observed_at'
    $eventType = Get-EventValue $Event 'event_type'
    if ([string]::IsNullOrWhiteSpace($eventType) -and $null -ne $Event.event) {
        $eventType = Get-EventValue $Event.event 'type'
    }
    $changeType = Get-EventValue $Event 'change_type'
    if ([string]::IsNullOrWhiteSpace($changeType) -and $null -ne $Event.event) {
        $changeType = Get-EventValue $Event.event 'change_type'
    }
    $path = ''
    if ($null -ne $Event.target) { $path = Get-EventValue $Event.target 'path' }
    $category = ''
    if ($null -ne $Event.event) { $category = Get-EventValue $Event.event 'category' }

    if (-not [string]::IsNullOrWhiteSpace($eventId)) {
        return Get-Sha256 ("EVENT_ID|$eventId")
    }

    return Get-Sha256 ((@(
        $eventType.ToUpperInvariant(),
        $category.ToUpperInvariant(),
        ($path -replace '/', '\').ToLowerInvariant(),
        $changeType.ToUpperInvariant(),
        $observedAt
    )) -join '|')
}

function Test-SelfGeneratedObservation(
    [string]$SourcePath,
    [string]$DataRoot,
    [string]$RuntimeRoot
) {
    if ([string]::IsNullOrWhiteSpace($SourcePath) -or
        [string]::IsNullOrWhiteSpace($DataRoot)) {
        return $false
    }

    try {
        $candidatePath = [Environment]::ExpandEnvironmentVariables($SourcePath)
        if (-not [System.IO.Path]::IsPathRooted($candidatePath)) {
            $candidatePath = Join-Path $RuntimeRoot $candidatePath
        }

        $candidatePath = [System.IO.Path]::GetFullPath($candidatePath)
        $dataPath = [System.IO.Path]::GetFullPath($DataRoot)

        $separator = [System.IO.Path]::DirectorySeparatorChar
        $dataPrefix = $dataPath.TrimEnd([char[]]@('\','/')) + $separator

        return (
            $candidatePath.Equals(
                $dataPath,
                [System.StringComparison]::OrdinalIgnoreCase
            ) -or
            $candidatePath.StartsWith(
                $dataPrefix,
                [System.StringComparison]::OrdinalIgnoreCase
            )
        )
    }
    catch {
        # Do not silently discard an observation if its path cannot be resolved.
        return $false
    }
}

function Get-Classification([object]$Event) {
    $eventType = ''
    $category = ''
    $changeType = ''
    $path = ''
    $patternType = [string](Get-BehaviorValue $Event 'pattern_type' '')
    $patternState = [string](Get-BehaviorValue $Event 'pattern_state' '')
    $reportType = [string](Get-BehaviorValue $Event 'report_type' '')
    $movementClass = [string](Get-BehaviorValue $Event 'movement_class' '')
    $sampleCount = 0
    $changeCount = 0
    $confidence = 0.0
    $deviation = 0.0

    if ($null -ne $Event.event) {
        $eventType = Get-EventValue $Event.event 'type'
        $category = Get-EventValue $Event.event 'category'
        $changeType = Get-EventValue $Event.event 'change_type'
    }
    if ($null -ne $Event.target) {
        $path = Get-EventValue $Event.target 'path'
    }

    try { $sampleCount = [int](Get-BehaviorValue $Event 'sample_count' 0) } catch { $sampleCount = 0 }
    try { $changeCount = [int](Get-BehaviorValue $Event 'change_count' 0) } catch { $changeCount = 0 }
    try { $confidence = [double](Get-BehaviorValue $Event 'confidence' 0) } catch { $confidence = 0.0 }
    try { $deviation = [double](Get-BehaviorValue $Event 'rhythm_deviation_percent' 0) } catch { $deviation = 0.0 }

    # ---------------------------------------------------------------
    # Rule 1: structural pattern observations.
    # A stable, high-confidence periodic pattern is routine evidence.
    # It remains available in GENERAL, but is not sent to Triage.
    # ---------------------------------------------------------------
    if ($eventType -eq 'FILE_ACTIVITY_PATTERN') {
        # INITIAL_PATTERN establishes the baseline. It is never promoted
        # to Triage merely because the first sample is VARIABLE or BURST.
        if ($reportType -eq 'INITIAL_PATTERN') {
            return [ordered]@{
                classification = 'GENERAL'
                reason = 'INITIAL_PATTERN_BASELINE'
                priority = 'LOW'
            }
        }

        if ($patternType -in @('PERIODIC','VARIABLE_PERIODIC') -and
            $patternState -eq 'STABLE' -and
            $confidence -ge 0.80 -and
            $deviation -lt 20) {
            return [ordered]@{
                classification = 'GENERAL'
                reason = 'STABLE_ROUTINE_PATTERN'
                priority = 'LOW'
            }
        }

        # Processor recognizes structural evidence only. Triage owns
        # interpretation, correlation and final outcome decisions.
        if ($patternState -in @('CHANGING','VARIABLE') -or
            $patternType -in @('BURST','IRREGULAR') -or
            $confidence -lt 0.50 -or
            $deviation -ge 40 -or
            $reportType -eq 'PATTERN_CHANGED') {
            return [ordered]@{
                classification = 'PENDING_MESSAGE'
                reason = 'ESTABLISHED_PATTERN_REQUIRES_TRIAGE'
                priority = if ($patternState -eq 'CHANGING' -or $deviation -ge 100) { 'HIGH' } else { 'NORMAL' }
            }
        }

        return [ordered]@{
            classification = 'GENERAL'
            reason = 'PATTERN_OBSERVATION'
            priority = 'LOW'
        }
    }

    # ---------------------------------------------------------------
    # Rule 2: log activity is a notification candidate.
    # Processor does not read the log. Response Triage owns extraction.
    # ---------------------------------------------------------------
    if ($category -eq 'LOG') {
        return [ordered]@{
            classification = 'PENDING_MESSAGE'
            reason = 'LOG_ACTIVITY_REQUIRES_TRIAGE'
            priority = 'NORMAL'
        }
    }

    # ---------------------------------------------------------------
    # Rule 3: signal/state and result/artifact movements can establish
    # or complete a lifecycle. Created/modified records go to Triage.
    # Deletion/move is normally supporting/general noise unless the
    # observation itself carries a stronger structural signal.
    # ---------------------------------------------------------------
    if ($category -in @('SIGNAL_OR_STATE','ARTIFACT_OR_RESULT')) {
        if ($eventType -in @('FILE_CREATED','FILE_MODIFIED')) {
            return [ordered]@{
                classification = 'PENDING_MESSAGE'
                reason = 'LIFECYCLE_EVIDENCE_REQUIRES_TRIAGE'
                priority = if ($category -eq 'ARTIFACT_OR_RESULT') { 'HIGH' } else { 'NORMAL' }
            }
        }

        if ($eventType -eq 'FILE_DELETED_OR_MOVED') {
            return [ordered]@{
                classification = 'GENERAL'
                reason = 'ROUTINE_REMOVAL_OR_MOVE'
                priority = 'LOW'
            }
        }
    }

    # ---------------------------------------------------------------
    # Rule 4: other file creation/modification is useful runtime
    # evidence but is not automatically a notification candidate.
    # ---------------------------------------------------------------
    if ($eventType -in @('FILE_CREATED','FILE_MODIFIED')) {
        return [ordered]@{
            classification = 'GENERAL'
            reason = 'STRUCTURAL_FILE_ACTIVITY'
            priority = 'LOW'
        }
    }

    # ---------------------------------------------------------------
    # Rule 5: delete/move is low-value by default. Observer already
    # records it; Processor does not promote it without stronger
    # structural evidence.
    # ---------------------------------------------------------------
    if ($eventType -eq 'FILE_DELETED_OR_MOVED') {
        return [ordered]@{
            classification = 'GENERAL'
            reason = 'ROUTINE_REMOVAL_OR_MOVE'
            priority = 'LOW'
        }
    }

    # Unknown event types remain visible to the general intelligence
    # table rather than being silently lost.
    return [ordered]@{
        classification = 'GENERAL'
        reason = 'UNCLASSIFIED_OBSERVATION'
        priority = 'LOW'
    }
}

function Get-PythonExecutable {
    foreach ($name in @('python.exe','python3.exe','py.exe')) {
        try {
            $command = Get-Command $name -ErrorAction Stop
            if ($null -ne $command -and -not [string]::IsNullOrWhiteSpace($command.Source)) {
                return $command.Source
            }
        }
        catch {}
    }

    return $null
}

if (Test-Path -LiteralPath $workerPath -PathType Leaf) {
    Log "INFO DATA_EVIDENCE_WORKER_RESOLVED path=$workerPath"
}
else {
    Log "ERROR DATA_EVIDENCE_WORKER_NOT_FOUND path=$workerPath"
    $workerPath = $null
}

function Test-DataEvidenceRunning {
    param(
        [string]$WorkerPath
    )

    if ([string]::IsNullOrWhiteSpace($WorkerPath)) {
        return $false
    }

    try {

        $normalizedWorkerPath = (
            [System.IO.Path]::GetFullPath($WorkerPath)
        ).ToLowerInvariant()

        $processes = @(
            Get-CimInstance Win32_Process -ErrorAction Stop |
            Where-Object {
                $_.CommandLine
            }
        )

        foreach ($process in $processes) {

            $processName = [string]$process.Name
            $commandLine = [string]$process.CommandLine

            # ---------------------------------------------
            # 1. PROCESS MUST BE PYTHON
            # ---------------------------------------------

            if (
                $processName -ine "python.exe" -and
                $processName -ine "python3.exe" -and
                $processName -ine "py.exe"
            ) {
                continue
            }

            # ---------------------------------------------
            # 2. NORMALIZE COMMAND LINE
            # ---------------------------------------------

            $normalizedCommandLine = (
                $commandLine.ToLowerInvariant()
            )

            # ---------------------------------------------
            # 3. SCRIPT PATH MUST BE PRESENT
            # ---------------------------------------------

            if (
                -not $normalizedCommandLine.Contains(
                    $normalizedWorkerPath
                )
            ) {
                continue
            }

            # ---------------------------------------------
            # 4. CONFIRMED PYTHON WORKER
            # ---------------------------------------------

            Log "INFO" (
                "DATA_EVIDENCE_PROCESS_MATCH " +
                "pid=$($process.ProcessId); " +
                "process=$processName; " +
                "path=$WorkerPath"
            )

            return $true
        }

        return $false
    }
    catch {

        Log "ERROR" (
            "DATA_EVIDENCE_PROCESS_CHECK_FAILED " +
            "error=$($_.Exception.Message)"
        )

        return $false
    }
}

function Start-DataEvidenceIfNeeded {
    param(
        [int]$PendingCount,
        [string]$TriageScriptPath
    )

    if ($PendingCount -le 0) {
        return $false
    }

    if ([string]::IsNullOrWhiteSpace($TriageScriptPath)) {
        Log 'WARN DATA_EVIDENCE_SCRIPT_NOT_RESOLVED pending_work_exists=true'
        return $false
    }

    if (-not (Test-Path -LiteralPath $TriageScriptPath -PathType Leaf)) {
        Log "ERROR DATA_EVIDENCE_SCRIPT_NOT_FOUND path=$TriageScriptPath"
        return $false
    }

    if (Test-DataEvidenceRunning $TriageScriptPath) {
        Log "INFO DATA_EVIDENCE_ALREADY_RUNNING path=$TriageScriptPath"
        return $false
    }

    $extension = [System.IO.Path]::GetExtension($TriageScriptPath).ToLowerInvariant()

    if ($extension -ne '.py') {
        Log "WARN DATA_EVIDENCE_UNSUPPORTED_SCRIPT_EXTENSION extension=$extension"
        return $false
    }

    $python = Get-PythonExecutable

    if ([string]::IsNullOrWhiteSpace($python)) {
        Log "ERROR DATA_EVIDENCE_PYTHON_NOT_FOUND path=$TriageScriptPath"
        return $false
    }

    try {
        $process = Start-Process `
            -FilePath $python `
            -ArgumentList @(
                '-u',
                "`"$TriageScriptPath`""
            ) `
            -WorkingDirectory (Split-Path -Parent $TriageScriptPath) `
            -WindowStyle Hidden `
            -PassThru `
            -ErrorAction Stop

        if ($null -eq $process) {
            throw 'Start-Process returned no process object.'
        }

        Log "INFO DATA_EVIDENCE_LAUNCH_REQUESTED pid=$($process.Id) runtime=python pending=$PendingCount path=$TriageScriptPath"

        return $true
    }
    catch {
        Log "ERROR DATA_EVIDENCE_START_FAILED error=$($_.Exception.Message) path=$TriageScriptPath"
        return $false
    }
}

    $runMode = if ($Continuous -and -not $Once) { 'CONTINUOUS' } else { 'RUN_ONCE' }
   Log "INFO START version=$ScriptVersion mode=$runMode journal=$journal"

do {
        $accepted = 0
        $pending = 0
        $general = 0
        $duplicates = 0
        $noise = 0
        $malformed = 0
        $cursorStart = 0L
        $cursorEnd = 0L

        if (-not (Test-Path -LiteralPath $journal -PathType Leaf)) {
            Log "INFO JOURNAL_NOT_FOUND path=$journal"
            if ($RunOnce) { break }
            Start-Sleep -Seconds $PollSeconds
            continue
        }

        $state = [ordered]@{
            schema_version = '1.0.0'
            offset = 0L
            journal_length = 0L
            last_run_at = $null
            processor_version = $ScriptVersion
        }

        if (Test-Path -LiteralPath $statePath -PathType Leaf) {
            try {
                $loaded = Get-Content -LiteralPath $statePath -Raw | ConvertFrom-Json
                if ($null -ne $loaded.offset) { $state.offset = [Math]::Max(0L, [long]$loaded.offset) }
                if ($null -ne $loaded.journal_length) { $state.journal_length = [Math]::Max(0L, [long]$loaded.journal_length) }
            }
            catch {
                Log "WARN STATE_READ_FAILED error=$($_.Exception.Message)"
                $state.offset = 0L
            }
        }

        $journalInfo = Get-Item -LiteralPath $journal
        if ($journalInfo.Length -lt [long]$state.offset) {
            Log "WARN JOURNAL_TRUNCATED_RESET old_offset=$($state.offset) new_offset=0"
            $state.offset = 0L
        }

        $cursorStart = [long]$state.offset
        $fs = [System.IO.File]::Open(
            $journal,
            [System.IO.FileMode]::Open,
            [System.IO.FileAccess]::Read,
            [System.IO.FileShare]::ReadWrite
        )
        try {
            $snapshotLength = [long]$fs.Length
            if ($cursorStart -gt $snapshotLength) { $cursorStart = 0L }
            $fs.Position = $cursorStart
            $remaining = $snapshotLength - $cursorStart
            if ($remaining -gt [int]::MaxValue) {
                throw "Observation journal batch is too large: $remaining bytes."
            }
            if ($remaining -le 0) {
                $buffer = New-Object byte[] 0
                $bytesRead = 0
            }
            else {
                $buffer = New-Object byte[] ([int]$remaining)
                $bytesRead = 0
                while ($bytesRead -lt $buffer.Length) {
                    $read = $fs.Read($buffer, $bytesRead, $buffer.Length - $bytesRead)
                    if ($read -le 0) { break }
                    $bytesRead += $read
                }
            }
        }
        finally { $fs.Dispose() }

        $chunk = [System.Text.Encoding]::UTF8.GetString($buffer, 0, $bytesRead)
        $completeText = $chunk
        $cursorEnd = $cursorStart + [long]$bytesRead

        # Never consume a partial final JSON line. The cursor stays before it.
        if ($completeText.Length -gt 0 -and -not $completeText.EndsWith("`n")) {
            $lastNewline = $completeText.LastIndexOf("`n")
            if ($lastNewline -lt 0) {
                $completeText = ''
                $cursorEnd = $cursorStart
            }
            else {
                $completeText = $completeText.Substring(0, $lastNewline + 1)
                $cursorEnd = $cursorStart + [System.Text.Encoding]::UTF8.GetByteCount($completeText)
            }
        }

        # Load the durable dedupe index once per batch.
        # The index is authoritative across cursor replay and processor restarts.
        $dedupeIndex = @{}
        if (Test-Path -LiteralPath $dedupeTable -PathType Leaf) {
            foreach ($knownLine in [System.IO.File]::ReadLines($dedupeTable)) {
                try {
                    $known = $knownLine | ConvertFrom-Json
                    if ($null -ne $known.event_id -and -not [string]::IsNullOrWhiteSpace([string]$known.event_id)) {
                        $dedupeIndex["ID:$([string]$known.event_id)"] = $true
                    }
                    if ($null -ne $known.fingerprint -and -not [string]::IsNullOrWhiteSpace([string]$known.fingerprint)) {
                        $dedupeIndex["FP:$([string]$known.fingerprint)"] = $true
                    }
                } catch {}
            }
        }

        if ($completeText.Length -gt 0) {
            $lines = @($completeText -split "`n")

            foreach ($rawLine in $lines) {
                $line = ([string]$rawLine).Trim()
                if ([string]::IsNullOrWhiteSpace($line)) { continue }

                try { $event = $line | ConvertFrom-Json -ErrorAction Stop }
                catch {
                    $malformed++
                    continue
                }

                if ($null -eq $event.identity -or $null -eq $event.event -or $null -eq $event.target) {
                    $malformed++
                    continue
                }

                $eventId = Get-EventValue $event.identity 'event_id'
                $observedAt = Get-EventValue $event.identity 'observed_at'
                $producer = Get-EventValue $event.identity 'producer'
                $eventType = Get-EventValue $event.event 'type'
                $category = Get-EventValue $event.event 'category'
                $changeType = Get-EventValue $event.event 'change_type'
                $source = Get-EventValue $event.target 'path'

                if ([string]::IsNullOrWhiteSpace($eventId) -or
                    [string]::IsNullOrWhiteSpace($eventType) -or
                    [string]::IsNullOrWhiteSpace($source)) {
                    $malformed++
                    continue
                }

                if (Test-SelfGeneratedObservation -SourcePath $source -DataRoot $dataRoot -RuntimeRoot $root) {
                    $noise++
                    continue
                }

                $fingerprint = Get-EventFingerprint $event
                $knownDuplicate = $dedupeIndex.ContainsKey("ID:$eventId") -or $dedupeIndex.ContainsKey("FP:$fingerprint")

                if ($knownDuplicate) {
                    $duplicates++
                    continue
                }

                $classification = Get-Classification $event
                $class = [string]$classification.classification
                $reason = [string]$classification.reason
                $priority = [string]$classification.priority

                $record = [ordered]@{
                    schema_version = '2.0.0'
                    record_type = if ($class -eq 'PENDING_MESSAGE') { 'MESSAGE_PENDING_OBSERVATION' } else { 'GENERAL_OBSERVATION' }
                    observation_id = $eventId
                    observed_at = $observedAt
                    processed_at = [DateTime]::UtcNow.ToString('o')
                    producer = $producer
                    event_type = $eventType
                    change_type = $changeType
                    category = $category
                    target_path = $source
                    classification = $class
                    classification_reason = $reason
                    priority_hint = $priority
                    source_observation = $eventId
                    processor_version = $ScriptVersion
                }

                if ($class -eq 'PENDING_MESSAGE') {
                    Write-JsonLine $messagePendingTable $record
                    $pending++
                }
                else {
                    Write-JsonLine $generalTable $record
                    $general++
                }

                Write-JsonLine $dedupeTable ([ordered]@{
                    schema_version = '2.0.0'
                    event_id = $eventId
                    fingerprint = $fingerprint
                    classification = $class
                    first_seen_at = [DateTime]::UtcNow.ToString('o')
                })
                $dedupeIndex["ID:$eventId"] = $true
                $dedupeIndex["FP:$fingerprint"] = $true

                $accepted++
            }
        }

        # Processor does not perform Triage. It only activates the
       # independent Triage worker when this batch produced pending evidence.
       $triageStarted = $false
       if ($pending -gt 0) {
           $triageStarted = Start-DataEvidenceIfNeeded -PendingCount $pending -TriageScriptPath $workerPath
       }

       $state.offset = [long]$cursorEnd
        $state.journal_length = [long]$journalInfo.Length
        $state.last_run_at = [DateTime]::UtcNow.ToString('o')
        $state.processor_version = $ScriptVersion
        $state.last_batch = [ordered]@{
            accepted = $accepted
            general = $general
            pending_message = $pending
            duplicates = $duplicates
            noise = $noise
            malformed = $malformed
            start_offset = $cursorStart
            end_offset = $cursorEnd
        }
        Write-StateAtomic $statePath $state

        if ($accepted -gt 0 -or $duplicates -gt 0 -or $malformed -gt 0 -or $pending -gt 0) {
            Log "BATCH accepted=$accepted general=$general pending=$pending duplicates=$duplicates noise=$noise malformed=$malformed triage_started=$triageStarted offset=$cursorStart->$cursorEnd"
        }

        if ($RunOnce) { break }
        Start-Sleep -Seconds $PollSeconds
    }
    while ($true)
  
}
catch {
    try { Log "FATAL PROCESSOR_FAILED error=$($_.Exception.Message)" } catch {}
    throw
}
finally {
    try { Log "INFO STOP version=$ScriptVersion" } catch {}
    if ($null -ne $lockStream) { $lockStream.Dispose() }
}