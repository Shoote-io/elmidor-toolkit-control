<#
========================================================================
ELMIDOR NEXUS - RUNTIME DATA OBSERVER
Runtime: Windows PowerShell 5.1+
========================================================================
#>

[CmdletBinding()]
param(
    [ValidateRange(1, 3600)]
    [int]$PollSeconds = 3,

    [ValidateRange(1, 1000000)]
    [int]$MaxTrackedFiles = 100000,

    [ValidateRange(1024, 10485760)]
    [int]$MaxTextBytes = 1048576,

    [ValidateRange(1, 10000)]
    [int]$MaxLinesPerFilePerCycle = 500,

    [ValidateRange(1, 86400)]
    [int]$ConsoleCooldownSeconds = 60,

    [string]$ProcessorPath = '',
    [ValidateRange(1, 300)][int]$ProcessorQuietSeconds = 5,
    [ValidateRange(5, 3600)][int]$ProcessorMaxWaitSeconds = 30,
    [ValidateRange(1, 3600)][int]$ProcessorMinIntervalSeconds = 10,
    [ValidateRange(0, 10)][int]$ProcessorMaxRetries = 3,
    [string[]]$ProcessorArguments = @(),
    [switch]$DisableProcessorLaunch,

    [switch]$ShowRoutineEvents,

    [switch]$ShowDataLines
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

# ---------------------------------------------------------------------
# 1. Runtime context
# ---------------------------------------------------------------------

$Component = 'runtime.observer'
$WorkerVersion = '1.0.0'
$SchemaVersion = '1.0.0'
$script:Stopped = $false
$script:LastObservationWriteSucceeded = $false
$script:LockStream = $null
$script:Utf8NoBom = New-Object System.Text.UTF8Encoding($false)
$script:LastConsoleEvent = @{}
$script:LastErrorTime = @{}
$script:ErrorCounts = @{}
$script:ProcessorProcess = $null
$script:LastObservationUtc = $null
$script:LastProcessorLaunchUtc = [DateTime]::MinValue
$script:ProcessorLaunchPending = $false
$script:ProcessorPendingSinceUtc = $null
$script:ProcessorRetryCount = 0
$script:ProcessorRetryAfterUtc = $null
$script:Counts = @{
    FilesCreated = 0
    FilesChanged = 0
    FilesRemoved = 0
    LinesObserved = 0
    EventsWritten = 0
    EventsSuppressed = 0
    Errors = 0
}

function Write-WorkerLog {
    param(
        [Parameter(Mandatory)][string]$Message,
        [ValidateSet('INFO', 'WARN', 'ERROR')]
        [string]$Level = 'INFO'
    )

    $timestamp = [DateTime]::UtcNow.ToString('o')
    $line = "[$timestamp][$Level][$Component] $Message"

    try {
        [System.IO.File]::AppendAllText(
            $script:LogPath,
            $line + [Environment]::NewLine,
            $script:Utf8NoBom
        )
    }
    catch {
        # Last-resort diagnostics if the configured log is unavailable.
        [Console]::Error.WriteLine($line)
    }
}

function Write-WorkerErrorOnce {
    param(
        [Parameter(Mandatory)][string]$Key,
        [Parameter(Mandatory)][string]$Message
    )

    $now = [DateTime]::UtcNow
    $script:Counts.Errors++

    if ($script:LastErrorTime.ContainsKey($Key)) {
        if (($now - $script:LastErrorTime[$Key]).TotalSeconds -lt 60) {
            if (-not $script:ErrorCounts.ContainsKey($Key)) {
                $script:ErrorCounts[$Key] = 0
            }
            $script:ErrorCounts[$Key]++
            return
        }
    }

    $repeatCount = 0
    if ($script:ErrorCounts.ContainsKey($Key)) {
        $repeatCount = $script:ErrorCounts[$Key]
        $script:ErrorCounts[$Key] = 0
    }

    $script:LastErrorTime[$Key] = $now
    $suffix = if ($repeatCount -gt 0) {
        " (repeated $repeatCount times since last report)"
    } else {
        ''
    }

    Write-WorkerLog -Level WARN -Message ($Message + $suffix)
}

function Get-ContextProperty {
    param(
        [Parameter(Mandatory)][object]$Object,
        [Parameter(Mandatory)][string[]]$Names
    )

    foreach ($name in $Names) {
        $property = $Object.PSObject.Properties[$name]
        if ($null -eq $property) { continue }

        $value = [string]$property.Value
        if (-not [string]::IsNullOrWhiteSpace($value)) {
            return $value
        }
    }

    return $null
}

if ([string]::IsNullOrWhiteSpace($env:NEXUS_CONTEXT_PATH)) {
    throw 'NEXUS_CONTEXT_PATH is missing.'
}

if (-not (Test-Path -LiteralPath $env:NEXUS_CONTEXT_PATH -PathType Leaf)) {
    throw "Runtime context file not found: $env:NEXUS_CONTEXT_PATH"
}

$Context = Get-Content -LiteralPath $env:NEXUS_CONTEXT_PATH -Raw |
    ConvertFrom-Json

if ($null -eq $Context.PATHS) {
    throw 'Runtime context must contain PATHS.'
}

$RuntimeRoot = Get-ContextProperty -Object $Context.PATHS -Names @(
    'ROOT', 'RUNTIME_ROOT'
)

if ([string]::IsNullOrWhiteSpace($RuntimeRoot)) {
    throw 'Runtime context PATHS.ROOT is missing.'
}

$RuntimeRoot = [Environment]::ExpandEnvironmentVariables($RuntimeRoot)
if (-not [System.IO.Path]::IsPathRooted($RuntimeRoot)) {
    $contextDirectory = Split-Path -Parent ([System.IO.Path]::GetFullPath($env:NEXUS_CONTEXT_PATH))
    $RuntimeRoot = Join-Path $contextDirectory $RuntimeRoot
}
$RuntimeRoot = [System.IO.Path]::GetFullPath($RuntimeRoot).TrimEnd('\')
if (-not (Test-Path -LiteralPath $RuntimeRoot -PathType Container)) {
    throw "Runtime root does not exist: $RuntimeRoot"
}

function Resolve-RuntimePath {
    param(
        [Parameter(Mandatory)]
        [string]$Path
    )

    if ([System.IO.Path]::IsPathRooted($Path)) {
        return [System.IO.Path]::GetFullPath($Path)
    }

    return [System.IO.Path]::GetFullPath(
        (Join-Path $RuntimeRoot $Path)
    )
}

# Prefer explicit paths from context; use relative defaults otherwise.
$EventsDirectory = Get-ContextProperty -Object $Context.PATHS -Names @(
    'EVENTS', 'EVENTS_ROOT', 'SCHEMA_EVENTS'
)
if ([string]::IsNullOrWhiteSpace($EventsDirectory)) {
    $EventsDirectory = Join-Path $RuntimeRoot 'NEXUS\SCHEMAS\events'
}

$LogDirectory = Get-ContextProperty -Object $Context.PATHS -Names @(
    'SERVICE_LOGS', 'LOGS', 'LOGS_ROOT'
)
if ([string]::IsNullOrWhiteSpace($LogDirectory)) {
    $LogDirectory = Join-Path $RuntimeRoot 'RUNTIME\LOGS'
}

$Datapolicy = Get-ContextProperty -Object $Context.PATHS -Names @(
    'SERVICE_DATA', 'DATA', 'DATA_ROOT'
)
if ([string]::IsNullOrWhiteSpace($Datapolicy)) {
    $Datapolicy = Join-Path $RuntimeRoot 'NEXUS\CONTRACTS\events'
}

$EventsDirectory = Resolve-RuntimePath -Path $EventsDirectory
$LogDirectory    = Resolve-RuntimePath -Path $LogDirectory
$Datapolicy      = Resolve-RuntimePath -Path $Datapolicy

$JournalPath = Join-Path $EventsDirectory 'runtime.observations.jsonl'
$StatePath = Join-Path $EventsDirectory 'runtime.state.json'
$ActivityStatePath = Join-Path $EventsDirectory 'runtime.active-changes.json'
$script:ActiveFileChanges = @{}
$LockPath = Join-Path $EventsDirectory 'runtime.observer.lock'
$script:LogPath = Join-Path $LogDirectory 'runtime.observer.log'
$contractPath = Join-Path $Datapolicy 'data.exclus.json'

if ([string]::IsNullOrWhiteSpace($ProcessorPath)) {
    $configuredProcessor = Get-ContextProperty -Object $Context.PATHS -Names @(
        'OBSERVATION_PROCESSOR', 'PROCESSOR', 'OBSERVATION_PROCESSOR_PATH'
    )
    if (-not [string]::IsNullOrWhiteSpace($configuredProcessor)) {
        $ProcessorPath = [Environment]::ExpandEnvironmentVariables($configuredProcessor)
        if (-not [System.IO.Path]::IsPathRooted($ProcessorPath)) {
            $ProcessorPath = Join-Path $RuntimeRoot $ProcessorPath
        }
    } else {
        $ProcessorPath = Join-Path $RuntimeRoot 'SYSTEM\EXECUTION\workers\runtime.processor.ps1'
    }
}
if (-not [string]::IsNullOrWhiteSpace($ProcessorPath)) {
    $ProcessorPath = [System.IO.Path]::GetFullPath([Environment]::ExpandEnvironmentVariables($ProcessorPath))
}

foreach ($directory in @($EventsDirectory, $LogDirectory, $Datapolicy)) {
    if (-not (Test-Path -LiteralPath $directory -PathType Container)) {
        New-Item -ItemType Directory -Path $directory -Force |
            Out-Null
    }
}

# ---------------------------------------------------------------------
# OBSERVER EXCLUSION CONTRACT
# ---------------------------------------------------------------------

$script:ObserverExclusionContract = $null

function Import-ObserverExclusionContract {

    if (-not (Test-Path -LiteralPath $contractPath -PathType Leaf)) {
        throw "Observer exclusion contract not found: $contractPath"
    }

    try {
        $contract = Get-Content `
            -LiteralPath $contractPath `
            -Raw `
            -Encoding UTF8 |
            ConvertFrom-Json -ErrorAction Stop

        if ($contract.schema_version -ne '1.0.0') {
            throw "Unsupported exclusion contract schema: $($contract.schema_version)"
        }

        if (-not $contract.enabled) {
            throw 'Observer exclusion contract is disabled.'
        }

        if ($null -eq $contract.exclusions) {
            throw 'Contract is missing the exclusions object.'
        }

        foreach ($property in @('file_names', 'exact_paths', 'directories', 'path_patterns')) {
            $ruleProperty = $contract.exclusions.PSObject.Properties[$property]
            if ($null -eq $ruleProperty -or $null -eq $ruleProperty.Value) {
                throw "Missing exclusion property: $property"
            }
            foreach ($rule in @($ruleProperty.Value)) {
                if ($rule -isnot [string] -or [string]::IsNullOrWhiteSpace($rule)) {
                    throw "Invalid exclusion rule in '$property'. Every rule must be a non-empty string."
                }
            }
        }

        $script:ObserverExclusionContract = $contract

        return $true
    }
    catch {
        throw "Unable to load observer exclusion contract: $($_.Exception.Message)"
    }
}

# ---------------------------------------------------------------------
# 2. Paths, exclusions and classification
# ---------------------------------------------------------------------

function Get-RelativePath {

    param(
        [string]$Path
    )

    $canonical =
        Get-CanonicalObservedPath `
            -Path $Path

    $rootPrefix =
        $RuntimeRoot.TrimEnd('\') + '\'

    if (
        $canonical.StartsWith(
            $rootPrefix,
            [System.StringComparison]::OrdinalIgnoreCase
        )
    ) {

        return $canonical.Substring(
            $rootPrefix.Length
        )
    }

    return $canonical
}

# ---------------------------------------------------------------------
# OBSERVED PATH IDENTITY
# ---------------------------------------------------------------------

function Repair-MojibakeText {
    param(
        [Parameter(Mandatory)]
        [string]$Text
    )

    if ([string]::IsNullOrEmpty($Text)) {
        return $Text
    }

    $looksCorrupted = $false

    foreach ($character in $Text.ToCharArray()) {
        $code = [int][char]$character

        if (
            $code -eq 0x00C3 -or
            $code -eq 0x00C2 -or
            $code -eq 0x00E2 -or
            $code -eq 0x00F0 -or
            $code -eq 0xFFFD
        ) {
            $looksCorrupted = $true
            break
        }
    }

    if (-not $looksCorrupted) {
        return $Text
    }

    try {
        $latin1 =
            [System.Text.Encoding]::GetEncoding(28591)

        $bytes =
            $latin1.GetBytes($Text)

        $repaired =
            [System.Text.Encoding]::UTF8.GetString($bytes)

        return $repaired
    }
    catch {
        return $Text
    }
}

function Get-CanonicalObservedPath {

    param(
        [Parameter(Mandatory)]
        [string]$Path
    )

    if ([string]::IsNullOrWhiteSpace($Path)) {
        return $Path
    }

    # Repair encoding representation first.
    $canonical =
        Repair-MojibakeText `
            -Text $Path

    # Normalize Unicode representation.
    $canonical =
        $canonical.Normalize(
            [System.Text.NormalizationForm]::FormC
        )

    # Normalize filesystem path representation.
    try {

        $canonical =
            [System.IO.Path]::GetFullPath(
                $canonical
            )
    }
    catch {
        # Keep normalized textual path if GetFullPath cannot resolve it.
    }

    return $canonical
}

function Get-ObservedPathKey {

    param(
        [Parameter(Mandatory)]
        [string]$Path
    )

    $canonical =
        Get-CanonicalObservedPath `
            -Path $Path

    return (
        $canonical.ToLowerInvariant()
    )
}

# Centralized file-name exclusions. These apply regardless of directory.
function Test-ExcludedPath {
    param(
        [Parameter(Mandatory)]
        [string]$Path
    )

    if ($null -eq $script:ObserverExclusionContract) {
        throw 'Observer exclusion contract has not been loaded.'
    }

    $full = [System.IO.Path]::GetFullPath($Path)
    $relative = (Get-RelativePath $full).Replace('/', '\').TrimStart('\')
    $name = [System.IO.Path]::GetFileName($full)
    $rules = $script:ObserverExclusionContract.exclusions

    foreach ($excludedName in @($rules.file_names)) {
        if ([string]::Equals($name, [string]$excludedName, [System.StringComparison]::OrdinalIgnoreCase)) {
            return $true
        }
    }

    foreach ($excludedPath in @($rules.exact_paths)) {
        $candidate = ([string]$excludedPath).Replace('/', '\').Trim('\')
        if ([string]::Equals($relative, $candidate, [System.StringComparison]::OrdinalIgnoreCase)) {
            return $true
        }
    }

    foreach ($directory in @($rules.directories)) {
        $candidate = ([string]$directory).Replace('/', '\').Trim('\')
        $prefix = $candidate + '\'
        if ([string]::Equals($relative, $candidate, [System.StringComparison]::OrdinalIgnoreCase) -or
            $relative.StartsWith($prefix, [System.StringComparison]::OrdinalIgnoreCase)) {
            return $true
        }
    }

    foreach ($pattern in @($rules.path_patterns)) {
        $candidate = ([string]$pattern).Replace('/', '\').TrimStart('\')
        if ($relative -like $candidate) { return $true }
    }

    # Permanent code-owned safety exclusions; the external contract cannot disable these.
    if ($name -match '(?i)\.(tmp|partial|download|lock)$') { return $true }
    if ($relative -match '(?i)(^|\\)(credentials|secrets|\.ssh)(\\|$)') { return $true }
    if ($name -match '(?i)(client_secret|refresh_token|access_token|password|credential|private_key)') { return $true }

    $protectedDirectories = @('.git', 'node_modules', 'bin', 'obj', 'cache', 'temp', 'tmp')
    foreach ($part in ($relative -split '\\')) {
        if ($protectedDirectories -contains $part.ToLowerInvariant()) { return $true }
    }

    $binaryExtensions = @(
        '.mp4', '.mov', '.mkv', '.avi', '.webm', '.mp3', '.wav', '.flac',
        '.jpg', '.jpeg', '.png', '.gif', '.webp', '.bmp', '.ico', '.zip',
        '.7z', '.rar', '.exe', '.dll', '.bin', '.pyc', '.db-wal', '.db-shm', '.iso'
    )
    $ext = [System.IO.Path]::GetExtension($full).ToLowerInvariant()
    if ($binaryExtensions -contains $ext) { return $true }

    return $false
}

function Get-EventCategory {
    param([string]$Path)

    $relative = (Get-RelativePath $Path).ToLowerInvariant()
    $ext = [System.IO.Path]::GetExtension($Path).ToLowerInvariant()

    if ($relative -match '(^|\\)logs?(\\|$)' -or $ext -eq '.log') {
        return 'LOG'
    }

    if ($relative -match '(^|\\)(signals?|state)(\\|$)' -or
        $relative -match '\.(done|signal|state)$') {
        return 'SIGNAL_OR_STATE'
    }

    if ($relative -match '(^|\\)(security|audit)(\\|$)') {
        return 'SECURITY'
    }

    if ($relative -match '(^|\\)(config|configuration|settings)(\\|$)' -or
        $relative -match '(?i)(^|\\)[^\\]*config[^\\]*(\\|$)') {
        return 'CONFIGURATION'
    }

    if ($relative -match '(^|\\)(workspaces\\media\\output|output|results?|artifacts?|payloads?)(\\|$)') {
        return 'ARTIFACT_OR_RESULT'
    }

    if ($ext -in @('.json', '.jsonl', '.csv', '.xml', '.txt', '.yaml', '.yml', '.md')) {
        return 'STRUCTURED_OR_TEXT_DATA'
    }

    return 'FILE_SYSTEM_CHANGE'
}

function Test-RoutineEvent {
    param([string]$Path)

    $relative = (Get-RelativePath $Path).ToLowerInvariant()

    if ($relative -match '(^|\\)heartbeat(\.json|\\|$)') { return $true }
    if ($relative -match '(^|\\)logs?\\') { return $true }
    if ($relative -match '(^|\\)(metrics|telemetry)\\') { return $true }
    if ($relative -match '(^|\\)runtime.surface(\.json|\\|$)') { return $true }

    return $false
}

function Test-ProcessorTrigger {
    param(
        [Parameter(Mandatory)][string]$EventType,
        [Parameter(Mandatory)][string]$SourcePath,
        [Parameter(Mandatory)][string]$Category,
        [Parameter(Mandatory)][string]$ImportanceHint,
        [string]$LineContent = ''
    )

    # Critical content in appended lines is actionable even when the source
    # is otherwise routine (for example, a log file containing an exception).
    if ($LineContent -match '(?i)\b(ERROR|FATAL|FAILED|EXCEPTION|ACCESS DENIED|UNAUTHORIZED|SECURITY VIOLATION)\b') {
        return $true
    }

    # Failures and security events always merit downstream attention.
    if ($EventType -match '(?i)(FAILED|ERROR|SECURITY)') {
        return $true
    }

    # Deletion/truncation/rewrite is actionable only for non-routine sources.
    if ($EventType -match '(?i)(DELETED|TRUNCATED|REWRITTEN)' -and
        -not (Test-RoutineEvent -Path $SourcePath)) {
        return $true
    }

    # State transitions, signals, output artifacts and config/security changes
    # are actionable. Routine heartbeat/log/telemetry churn is not.
    if ($Category -in @('SIGNAL_OR_STATE', 'ARTIFACT_OR_RESULT', 'SECURITY', 'CONFIGURATION')) {
        return $true
    }

    if (Test-RoutineEvent -Path $SourcePath) { return $false }
    if ($Category -eq 'LOG') { return $false }

    # LOW importance is retained as evidence but must not launch the processor.
    if ($ImportanceHint -eq 'LOW') { return $false }

    return $false
}

function Test-TextFile {
    param([string]$Path, [long]$Length)

    # MaxTextBytes is a per-cycle read bound, not a maximum file size.
    $ext = [System.IO.Path]::GetExtension($Path).ToLowerInvariant()
    return $ext -in @(
        '.log', '.txt', '.jsonl', '.csv', '.xml',
        '.yaml', '.yml', '.md', '.json'
    )
}


function Get-FilePrefixInfo {
    param(
        [Parameter(Mandatory)]
        [string]$Path
    )

    $stream = $null
    $sha = $null

    try {
        $shareMode =
            [System.IO.FileShare]::ReadWrite -bor
            [System.IO.FileShare]::Delete

        $stream = [System.IO.File]::Open(
            $Path,
            [System.IO.FileMode]::Open,
            [System.IO.FileAccess]::Read,
            $shareMode
        )

        $count = [int][Math]::Min(
            [long]4096,
            [long]$stream.Length
        )

        if ($count -le 0) {
            return [pscustomobject]@{
                prefix_length = 0
                prefix_hash   = ''
            }
        }

        $bytes = New-Object byte[] $count
        $totalRead = 0

        while ($totalRead -lt $count) {
            $read = $stream.Read(
                $bytes,
                $totalRead,
                ($count - $totalRead)
            )

            if ($read -le 0) {
                break
            }

            $totalRead += $read
        }

        if ($totalRead -le 0) {
            return [pscustomobject]@{
                prefix_length = 0
                prefix_hash   = ''
            }
        }

        if ($totalRead -lt $count) {
            $actualBytes = New-Object byte[] $totalRead

            [Array]::Copy(
                $bytes,
                $actualBytes,
                $totalRead
            )

            $bytes = $actualBytes
        }

        $sha = [System.Security.Cryptography.SHA256]::Create()

        $hashBytes = $sha.ComputeHash($bytes)

        $hash = (
            [BitConverter]::ToString($hashBytes)
        ).Replace('-', '').ToLowerInvariant()

        return [pscustomobject]@{
            prefix_length = [int]$totalRead
            prefix_hash   = [string]$hash
        }
    }
    catch [System.IO.FileNotFoundException] {
        return [pscustomobject]@{
            prefix_length = 0
            prefix_hash   = ''
        }
    }
    catch [System.IO.DirectoryNotFoundException] {
        return [pscustomobject]@{
            prefix_length = 0
            prefix_hash   = ''
        }
    }
    catch [System.IO.IOException] {
        return [pscustomobject]@{
            prefix_length = 0
            prefix_hash   = ''
        }
    }
    finally {
        if ($null -ne $sha) {
            $sha.Dispose()
        }

        if ($null -ne $stream) {
            $stream.Dispose()
        }
    }
}

function Get-ExistingLineCount {
    param(
        [Parameter(Mandatory)][string]$Path,
        [long]$Offset = -1
    )

    $stream = $null
    $count = [long]0
    $lastWasCR = $false
    try {
        $stream = New-Object System.IO.FileStream(
            $Path,
            [System.IO.FileMode]::Open,
            [System.IO.FileAccess]::Read,
            [System.IO.FileShare]::ReadWrite
        )
        $remaining = if ($Offset -lt 0) { [long]$stream.Length } else { [Math]::Min([long]$stream.Length, [long]$Offset) }
        $buffer = New-Object byte[] 65536
        while ($remaining -gt 0) {
            $toRead = [int][Math]::Min([long]$buffer.Length, $remaining)
            $read = $stream.Read($buffer, 0, $toRead)
            if ($read -le 0) { break }
            $remaining -= $read
            for ($i = 0; $i -lt $read; $i++) {
                $b = [int]$buffer[$i]
                if ($b -eq 13) {
                    $count++
                    $lastWasCR = $true
                }
                elseif ($b -eq 10) {
                    if (-not $lastWasCR) { $count++ }
                    $lastWasCR = $false
                }
                else {
                    $lastWasCR = $false
                }
            }
        }
        return [long]$count
    }
    finally {
        if ($null -ne $stream) { $stream.Dispose() }
    }
}

function New-TextCursorAtEnd {
    param(
        [Parameter(Mandatory)][string]$Path,
        [Parameter(Mandatory)][long]$Length
    )

    $lineNumber = [long]0
    $pending = ''

    if ($Length -gt 0) {
        $lineNumber = Get-ExistingLineCount -Path $Path

        if ($Length -le $MaxTextBytes) {
            $bytes = [System.IO.File]::ReadAllBytes($Path)
            $text = [System.Text.Encoding]::UTF8.GetString($bytes)
            $endsWithTerminator = $text.EndsWith("`n") -or $text.EndsWith("`r")
            if (-not $endsWithTerminator) {
                $lastBreak = [Math]::Max($text.LastIndexOf("`n"), $text.LastIndexOf("`r"))
                $pending = if ($lastBreak -ge 0) { $text.Substring($lastBreak + 1) } else { $text }
            }
            # Large baseline files are counted by streaming. We deliberately
            # do not retain a potentially unbounded historical partial line.
        }
    }

    $prefix = Get-FilePrefixInfo -Path $Path
    return @{
        offset = [long]$Length
        pending = [string]$pending
        line_number = [long]$lineNumber
        generation = 1
        prefix_length = [int]$prefix.prefix_length
        prefix_hash = [string]$prefix.prefix_hash
    }
}

# ---------------------------------------------------------------------
# 3. Snapshot collection
# ---------------------------------------------------------------------

function Get-LiveSnapshot {
    $snapshot = @{}
    $stack = New-Object 'System.Collections.Generic.Stack[string]'
    $stack.Push($RuntimeRoot)
    $scanFailed = $false

    while ($stack.Count -gt 0) {
        $directory = $stack.Pop()

        try {
            foreach ($child in @(Get-ChildItem -LiteralPath $directory `
                -Directory -Force -ErrorAction Stop)) {

                if (-not (Test-ExcludedPath $child.FullName)) {
                    $stack.Push($child.FullName)
                }
            }

            foreach ($file in @(Get-ChildItem -LiteralPath $directory `
                -File -Force -ErrorAction Stop)) {

                if (Test-ExcludedPath $file.FullName) { continue }

                $canonicalPath =
    Get-CanonicalObservedPath `
        -Path ([string]$file.FullName)

$key =
    Get-ObservedPathKey `
        -Path $canonicalPath

$snapshot[$key] = @{
    path = $canonicalPath
    length = [long]$file.Length
    ticks = [long]$file.LastWriteTimeUtc.Ticks
}

                if ($snapshot.Count -gt $MaxTrackedFiles) {
                    throw "MaxTrackedFiles exceeded: $MaxTrackedFiles"
                }
            }
        }
        catch {
            $scanFailed = $true
            Write-WorkerErrorOnce `
                -Key "SCAN:$directory" `
                -Message "Directory scan incomplete at '$directory': $($_.Exception.Message)"
            if ($_.Exception.Message -match 'MaxTrackedFiles exceeded') {
                throw
            }
        }
    }

    if ($scanFailed) {
        throw 'SNAPSHOT_INCOMPLETE: refusing to reconcile an incomplete filesystem scan.'
    }

    return $snapshot
}

# ---------------------------------------------------------------------
# 4. Observation Payload Sanitizer
# ---------------------------------------------------------------------

function ConvertTo-SparseObservationValue {
    param(
        [AllowNull()]
        [object]$Value
    )

    if ($null -eq $Value) {
        return $null
    }

    if ($Value -is [string]) {
        if ([string]::IsNullOrWhiteSpace($Value)) {
            return $null
        }

        return $Value
    }

    if ($Value -is [System.Collections.IDictionary]) {
        $result = [ordered]@{}

        foreach ($key in $Value.Keys) {
            $cleanValue = ConvertTo-SparseObservationValue `
                -Value $Value[$key]

            if ($null -ne $cleanValue) {
                $result[[string]$key] = $cleanValue
            }
        }

        if ($result.Count -eq 0) {
            return $null
        }

        return $result
    }

    if (
        $Value -is [System.Collections.IEnumerable] -and
        $Value -isnot [string]
    ) {
        $items = [System.Collections.Generic.List[object]]::new()

        foreach ($item in $Value) {
            $cleanItem = ConvertTo-SparseObservationValue `
                -Value $item

            if ($null -ne $cleanItem) {
                $items.Add($cleanItem)
            }
        }

        if ($items.Count -eq 0) {
            return $null
        }

        return ,($items.ToArray())
    }

    # Preserve meaningful values such as:
    # false, 0, 1, and other numeric values.
    return $Value
}

# ---------------------------------------------------------------------
# 4. Durable JSONL Event Writer
# ---------------------------------------------------------------------

function Write-Observation {
    param(
        [Parameter(Mandatory)]
        [ValidateNotNullOrEmpty()]
        [string]$EventType,

        [Parameter(Mandatory)]
        [ValidateNotNullOrEmpty()]
        [string]$SourcePath,

        [string]$Category = 'STRUCTURED_OR_TEXT_DATA',

        [string]$ChangeType = 'UNKNOWN',

        [long]$LineNumber = 0,

        [string]$LineContent = $null,

        [string]$Reason = $null,

        [hashtable]$ActivitySummary = $null,

        [hashtable]$Evidence = $null,

        [hashtable]$Origin = $null,

        [hashtable]$Correlation = $null,

        [hashtable]$Behavior = $null,

        [hashtable]$Signals = $null
    )

    $script:LastObservationWriteSucceeded = $false

    # -----------------------------------------------------------------
    # 1. Validate source
    # -----------------------------------------------------------------

    if (
        [string]::IsNullOrWhiteSpace($EventType) -or
        [string]::IsNullOrWhiteSpace($SourcePath)
    ) {
        $script:Counts.EventsSuppressed++
        return
    }

    if (Test-ExcludedPath -Path $SourcePath) {
        $script:Counts.EventsSuppressed++
        return
    }

    $relative = Get-RelativePath $SourcePath

    if ([string]::IsNullOrWhiteSpace($relative)) {
        $script:Counts.EventsSuppressed++
        return
    }

    # -----------------------------------------------------------------
    # 2. Normalize event identity
    # -----------------------------------------------------------------

    $normalizedType = $EventType.Trim().ToUpperInvariant()

    $normalizedCategory = 'UNCLASSIFIED'

    if (-not [string]::IsNullOrWhiteSpace($Category)) {
        $normalizedCategory = $Category.Trim().ToUpperInvariant()
    }

    $normalizedChange = $null

    if (
        -not [string]::IsNullOrWhiteSpace($ChangeType) -and
        $ChangeType.Trim().ToUpperInvariant() -ne 'UNKNOWN'
    ) {
        $normalizedChange = $ChangeType.Trim().ToUpperInvariant()
    }

    $isDataLine = ($normalizedType -eq 'DATA_LINE_OBSERVED')
    $routine = Test-RoutineEvent $SourcePath

    $observedAt = [DateTimeOffset]::UtcNow.ToString('o')
    $eventId = [guid]::NewGuid().ToString()

    # -----------------------------------------------------------------
    # 3. Build identity
    # -----------------------------------------------------------------

    $identity = [ordered]@{
        event_id = $eventId
        observed_at = $observedAt
        producer = $Component
    }

    if (-not [string]::IsNullOrWhiteSpace([string]$WorkerVersion)) {
        $identity['producer_version'] = $WorkerVersion
    }

    $identity = ConvertTo-SparseObservationValue -Value $identity

    # -----------------------------------------------------------------
    # 4. Build event description
    # -----------------------------------------------------------------

    $eventInfo = [ordered]@{
        type = $normalizedType
        category = $normalizedCategory
    }

    if ($null -ne $normalizedChange) {
        $eventInfo['change_type'] = $normalizedChange
    }

    # -----------------------------------------------------------------
    # 5. Build target
    # -----------------------------------------------------------------

    $target = [ordered]@{
        entity_type = 'FILE'
        path = $relative
    }

    $fileName = [System.IO.Path]::GetFileName($SourcePath)
    $extension = [System.IO.Path]::GetExtension($SourcePath)

    if (-not [string]::IsNullOrWhiteSpace($fileName)) {
        $target['name'] = $fileName
    }

    if (-not [string]::IsNullOrWhiteSpace($extension)) {
        $target['extension'] = $extension
    }

    # -----------------------------------------------------------------
    # 6. Build evidence
    # -----------------------------------------------------------------

    $eventEvidence = [ordered]@{
        detection_method = 'SNAPSHOT_COMPARISON'
    }

    if ($isDataLine) {
        if ($LineNumber -gt 0) {
            $eventEvidence['line_number'] = $LineNumber
        }

        if (-not [string]::IsNullOrWhiteSpace($LineContent)) {
            $eventEvidence['line_content'] = $LineContent
        }
    }

    if ($null -ne $Evidence) {
        foreach ($key in $Evidence.Keys) {
            $eventEvidence[$key] = $Evidence[$key]
        }
    }

    # ActivitySummary is not duplicated in evidence.
    # It belongs to behavior because it describes movement patterns.

    $eventEvidence = ConvertTo-SparseObservationValue `
        -Value $eventEvidence

    # -----------------------------------------------------------------
    # 7. Build correlation
    # -----------------------------------------------------------------

    $eventCorrelation = [ordered]@{}

    if ($null -ne $Correlation) {
        foreach ($key in $Correlation.Keys) {
            $eventCorrelation[$key] = $Correlation[$key]
        }
    }

    $eventCorrelation = ConvertTo-SparseObservationValue `
        -Value $eventCorrelation

    # -----------------------------------------------------------------
    # 8. Build behavior
    # -----------------------------------------------------------------

    $eventBehavior = [ordered]@{}

    if ($null -ne $ActivitySummary) {
        foreach ($key in $ActivitySummary.Keys) {
            $eventBehavior[$key] = $ActivitySummary[$key]
        }
    }

    if ($null -ne $Behavior) {
        foreach ($key in $Behavior.Keys) {
            $eventBehavior[$key] = $Behavior[$key]
        }
    }

    $eventBehavior = ConvertTo-SparseObservationValue `
        -Value $eventBehavior

    # -----------------------------------------------------------------
    # 9. Build attention index
    # -----------------------------------------------------------------

    $attentionReasons = [System.Collections.Generic.List[string]]::new()

    $notificationCandidate = $false

    # Event type indicators
    if ($normalizedType -match 'FAILED|FAILURE') {
        $attentionReasons.Add('FAILURE_DETECTED')
    }

    if ($normalizedType -match 'ERROR|EXCEPTION') {
        $attentionReasons.Add('ERROR_DETECTED')
    }

    if ($normalizedType -match 'WARNING|WARN') {
        $attentionReasons.Add('WARNING_DETECTED')
    }

    if ($normalizedType -match 'COMPLETED|SUCCESS') {
        $attentionReasons.Add('COMPLETION_DETECTED')
    }

    # Text-line indicators
    if (
        $isDataLine -and
        $LineContent -match '(?i)\b(FATAL|ERROR|FAILED|EXCEPTION|ACCESS DENIED|UNAUTHORIZED|SECURITY VIOLATION)\b'
    ) {
        $attentionReasons.Add('ERROR_INDICATOR_IN_DATA')
    }

    # Only notification-relevant hints are accepted.
    $attentionSignalKeys = @(
        'failure_candidate',
        'error_candidate',
        'warning_candidate',
        'completion_candidate',
        'anomaly_candidate',
        'notification_candidate'
    )

    if ($null -ne $Signals) {
        foreach ($key in $attentionSignalKeys) {
            if (
                $Signals.ContainsKey($key) -and
                [bool]$Signals[$key]
            ) {
                $attentionReasons.Add(
                    ('SIGNAL_' + $key.ToUpperInvariant())
                )
            }
        }
    }

    if ($attentionReasons.Count -gt 0) {
        $notificationCandidate = $true
    }

    $attentionIndex = $null

    if ($notificationCandidate) {
        $attentionIndex = [ordered]@{
            notification_candidate = $true
            reason_codes = @($attentionReasons.ToArray())
            assessed_by = 'OBSERVER'
            final_decision = $false
        }
    }

    # -----------------------------------------------------------------
    # 10. Build reason
    # -----------------------------------------------------------------

    $reasonCode = $normalizedType

    if ([string]::IsNullOrWhiteSpace($Reason)) {
        $reasonText = "Movement detected: $normalizedType."
    }
    else {
        $reasonText = $Reason.Trim()
    }

    $eventReason = [ordered]@{
        code = $reasonCode
        description = $reasonText
    }

    $eventReason = ConvertTo-SparseObservationValue `
        -Value $eventReason

    # -----------------------------------------------------------------
    # 11. Assemble sparse event
    # -----------------------------------------------------------------

    $event = [ordered]@{
        schema_version = '1.0.0'
        identity = $identity
        event = $eventInfo
        target = $target
        evidence = $eventEvidence
        reason = $eventReason
    }

    if ($null -ne $eventCorrelation) {
        $event['correlation'] = $eventCorrelation
    }

    if ($null -ne $eventBehavior) {
        $event['behavior'] = $eventBehavior
    }

    if ($null -ne $attentionIndex) {
        $event['attention_index'] = $attentionIndex
    }

    # Final recursive cleanup.
    $event = ConvertTo-SparseObservationValue -Value $event

    # -----------------------------------------------------------------
    # 12. Serialize event
    # -----------------------------------------------------------------

    try {
        $json = ConvertTo-Json `
            -InputObject $event `
            -Depth 15 `
            -Compress

        if ([string]::IsNullOrWhiteSpace($json)) {
            throw 'Event serialization returned an empty JSON payload.'
        }
    }
    catch {
        Write-WorkerErrorOnce `
            -Key 'EVENT:SERIALIZATION' `
            -Message "Could not serialize observation event: $($_.Exception.Message)"

        return
    }

    # -----------------------------------------------------------------
    # 13. Append to durable JSONL journal
    # -----------------------------------------------------------------

    try {
        [System.IO.File]::AppendAllText(
            $JournalPath,
            $json + [Environment]::NewLine,
            $script:Utf8NoBom
        )

        $script:Counts.EventsWritten++
        $script:LastObservationWriteSucceeded = $true
    }
    catch {
        Write-WorkerErrorOnce `
            -Key 'JOURNAL:WRITE' `
            -Message "Could not append observation event to the event journal: $($_.Exception.Message)"

        return
    }

    # -----------------------------------------------------------------
    # 14. Register processor work
    # -----------------------------------------------------------------

    try {
        $importanceHint = 'NORMAL'

        if ($notificationCandidate) {
            $importanceHint = 'HIGH'
        }
        elseif ($routine) {
            $importanceHint = 'LOW'
        }

        if (Test-ProcessorTrigger `
            -EventType $normalizedType `
            -SourcePath $SourcePath `
            -Category $normalizedCategory `
            -ImportanceHint $importanceHint `
            -LineContent ([string]$LineContent)) {

            Register-ProcessorWork
        }
    }
    catch {
        Write-WorkerErrorOnce `
            -Key 'PROCESSOR:TRIGGER' `
            -Message "Could not register processor work: $($_.Exception.Message)"
    }

    # -----------------------------------------------------------------
    # 15. Console output
    # -----------------------------------------------------------------

    if ($isDataLine) {
        if ($ShowDataLines) {
            Write-Host "[$normalizedType][$normalizedCategory] $relative`:$LineNumber"
        }
        else {
            $script:Counts.EventsSuppressed++
        }

        return
    }

    $consoleKey = "$normalizedType|$relative"

    $show = $ShowRoutineEvents -or
            (-not $routine) -or
            $notificationCandidate

    if (-not $show) {
        $script:Counts.EventsSuppressed++
        return
    }

    $now = [DateTime]::UtcNow
    $allowed = $true

    if ($script:LastConsoleEvent.ContainsKey($consoleKey)) {
        $allowed = (
            ($now - $script:LastConsoleEvent[$consoleKey]).TotalSeconds `
                -ge $ConsoleCooldownSeconds
        )
    }

    if ($notificationCandidate -or $allowed) {
        $script:LastConsoleEvent[$consoleKey] = $now

        Write-Host "[$normalizedType][$normalizedCategory] $relative"
    }
    else {
        $script:Counts.EventsSuppressed++
    }
}

# ---------------------------------------------------------------------
# 5. File-activity aggregation
# ---------------------------------------------------------------------

function Save-ActiveFileChanges {

    $items = @()

    foreach ($key in @($script:ActiveFileChanges.Keys)) {

        $a = $script:ActiveFileChanges[$key]

        $intervals = @(
            $a.intervals |
                ForEach-Object { [double]$_ }
        )

        $times = @(
            $a.change_times |
                ForEach-Object { [string]$_ }
        )

        $frequency = $null

        if ($intervals.Count -gt 0) {
            $frequency = [Math]::Round(
                (($intervals | Measure-Object -Average).Average),
                2
            )
        }

        $items += [ordered]@{

            key = [string]$key
            entity_type = 'file_activity'
            path = [string]$a.path
            status = 'ACTIVE'

            first_seen_at = [string]$a.started_at
            last_change_at = [string]$a.last_change_at

            start_length = [long]$a.start_length
            last_length = [long]$a.last_length

            change_count = [int]$a.change_count

            change_times = @($times)
            intervals_seconds = @($intervals)

            estimated_frequency_seconds = $frequency

            baseline_frequency_seconds = $a.baseline_frequency_seconds
            current_frequency_seconds = $a.current_frequency_seconds
            rhythm_deviation_percent = $a.rhythm_deviation_percent

            pattern_type = [string]$a.pattern_type
            pattern_state = [string]$a.pattern_state
            pattern_confidence = $a.pattern_confidence
            sample_count = [int]$a.sample_count

            last_pattern_change_at = $a.last_pattern_change_at

            first_event_reported_at = $a.first_event_reported_at
            first_event_signature = [string]$a.first_event_signature

            last_reported_at = $a.last_reported_at
            last_reported_signature = [string]$a.last_reported_signature

            report_state = [string]$a.report_state

            evidence = [ordered]@{
                event_types = @($a.event_types)
                related_command_ids = @($a.related_command_ids)
                related_group_id = $a.related_group_id
            }
        }
    }

    $doc = [ordered]@{
        schema_version = '2.1.0'
        updated_at = [DateTimeOffset]::UtcNow.ToString('o')
        active = @($items)
    }

    $tmp = "$ActivityStatePath.tmp"

    [System.IO.File]::WriteAllText(
        $tmp,
        (
            ConvertTo-Json `
                -InputObject $doc `
                -Depth 15
        ),
        $script:Utf8NoBom
    )

    if (
        Test-Path `
            -LiteralPath $ActivityStatePath `
            -PathType Leaf
    ) {
        try {
            [System.IO.File]::Replace(
                $tmp,
                $ActivityStatePath,
                "$ActivityStatePath.bak",
                $true
            )
        }
        catch {
            Move-Item `
                -LiteralPath $tmp `
                -Destination $ActivityStatePath `
                -Force
        }
    }
    else {
        Move-Item `
            -LiteralPath $tmp `
            -Destination $ActivityStatePath `
            -Force
    }
}

function Import-ActiveFileChanges {

    foreach (
        $candidate in @(
            $ActivityStatePath,
            "$ActivityStatePath.bak"
        )
    ) {

        if (
            -not (
                Test-Path `
                    -LiteralPath $candidate `
                    -PathType Leaf
            )
        ) {
            continue
        }

        try {

            $doc = Get-Content `
                -LiteralPath $candidate `
                -Raw |
                ConvertFrom-Json

            foreach ($item in @($doc.active)) {

                if (
                    -not $item.key -or
                    -not $item.path
                ) {
                    continue
                }

                if (
                    Test-ExcludedPath `
                        -Path ([string]$item.path)
                ) {

                    Write-WorkerLog `
                        "ACTIVE_CHANGE_DROPPED_EXCLUDED path=$($item.path)"

                    continue
                }

$intervalValues = @()

$intervalProperty = $null

if ($item.PSObject.Properties['intervals_seconds']) {
    $intervalProperty = $item.PSObject.Properties['intervals_seconds']
}
elseif ($item.PSObject.Properties['intervals']) {
    $intervalProperty = $item.PSObject.Properties['intervals']
}

if (
    $null -ne $intervalProperty -and
    $null -ne $intervalProperty.Value
) {
    $intervalValues = @(
        $intervalProperty.Value |
            ForEach-Object {
                [double]$_
            } |
            Where-Object {
                $_ -gt 0
            } |
            Select-Object -Last 8
    )
}

                $times = @()

                if ($item.change_times) {
                    $times = @(
                        $item.change_times |
                            ForEach-Object { [string]$_ } |
                            Select-Object -Last 9
                    )
                }

                $startedAt = if ($item.first_seen_at) {
                    [string]$item.first_seen_at
                }
                else {
                    [string]$item.started_at
                }

                $patternType = if ($item.pattern_type) {
                    [string]$item.pattern_type
                }
                else {
                    'UNKNOWN'
                }

                $patternState = if ($item.pattern_state) {
                    [string]$item.pattern_state
                }
                elseif ($item.pattern_status) {
                    [string]$item.pattern_status
                }
                else {
                    'LEARNING'
                }

                $reportState = if ($item.report_state) {
                    [string]$item.report_state
                }
                else {
                    'PENDING'
                }

                $eventTypes = @()

                if ($item.evidence.event_types) {
                    $eventTypes = @(
                        $item.evidence.event_types
                    )
                }

                $relatedCommandIds = @()

                if ($item.evidence.related_command_ids) {
                    $relatedCommandIds = @(
                        $item.evidence.related_command_ids
                    )
                }

                $script:ActiveFileChanges[
                    [string]$item.key
                ] = @{

                    path = [string]$item.path

                    started_at = $startedAt
                    last_change_at = [string]$item.last_change_at

                    start_length = [long]$item.start_length
                    last_length = [long]$item.last_length

                    change_count = [int]$item.change_count

                    intervals = @($intervalValues)
                    change_times = @($times)

                    baseline_frequency_seconds =
                        $item.baseline_frequency_seconds

                    current_frequency_seconds =
                        $item.current_frequency_seconds

                    rhythm_deviation_percent =
                        $item.rhythm_deviation_percent

                    pattern_type = $patternType
                    pattern_state = $patternState
                    pattern_confidence = $item.pattern_confidence

                    sample_count = [int]$intervalValues.Count

                    last_pattern_change_at =
                        $item.last_pattern_change_at

                    first_event_reported_at =
                        $item.first_event_reported_at

                    first_event_signature =
                        [string]$item.first_event_signature

                    report_state = $reportState

                    last_reported_at = $item.last_reported_at

                    last_reported_signature =
                        [string]$item.last_reported_signature

                    event_types = @($eventTypes)

                    related_command_ids =
                        @($relatedCommandIds)

                    related_group_id =
                        $item.evidence.related_group_id
                }
            }

            Write-WorkerLog `
                "ACTIVE_CHANGE_STATE_RESTORED count=$($script:ActiveFileChanges.Count) source=$candidate"

            return
        }
        catch {

    Write-WorkerErrorOnce `
        -Key "ACTIVITY_STATE:$candidate" `
        -Message "Could not restore active file-change state from $candidate. Error=$($_.Exception.GetType().FullName): $($_.Exception.Message)"
}
    }
}

function Get-FileActivityPattern {

    param(
        [Parameter(Mandatory)]
        [hashtable]$Activity
    )

    $intervals = @(
        $Activity.intervals |
            ForEach-Object { [double]$_ } |
            Where-Object { $_ -gt 0 } |
            Select-Object -Last 8
    )

    $sampleCount = $intervals.Count

    if ($sampleCount -lt 2) {

        return [ordered]@{
            type = 'UNKNOWN'
            state = 'LEARNING'
            confidence = 0.0
            sample_count = $sampleCount
            estimated_interval_seconds = $null
            baseline_interval_seconds = $null
            deviation_percent = $null
        }
    }

    $sorted = @($intervals | Sort-Object)

    $middle = [int][Math]::Floor($sorted.Count / 2)

    if (($sorted.Count % 2) -eq 0) {
        $median = (
            [double]$sorted[$middle - 1] +
            [double]$sorted[$middle]
        ) / 2
    }
    else {
        $median = [double]$sorted[$middle]
    }

    $average = [Math]::Round(
        (($intervals | Measure-Object -Average).Average),
        2
    )

    $deviations = @(
        $intervals |
            ForEach-Object {
                if ($median -gt 0) {
                    [Math]::Abs(($_ - $median) / $median)
                }
                else {
                    0
                }
            }
    )

    $meanDeviation = [double](
        ($deviations | Measure-Object -Average).Average
    )

    $deviationPercent = [Math]::Round(
        ($meanDeviation * 100),
        2
    )

    $regular = $meanDeviation -le 0.20
    $veryRegular = $meanDeviation -le 0.10

    # -------------------------------------------------------------
    # Baseline frequency.
    # -------------------------------------------------------------

    $baseline = $null

    if (
        $null -ne $Activity.baseline_frequency_seconds -and
        [double]$Activity.baseline_frequency_seconds -gt 0
    ) {
        $baseline = [double]$Activity.baseline_frequency_seconds
    }
    else {
        $baseline = $median
    }

    # -------------------------------------------------------------
    # Current frequency uses only the last three intervals.
    # -------------------------------------------------------------

    $currentWindow = @(
        $intervals |
            Select-Object -Last 3
    )

    $currentSorted = @(
        $currentWindow |
            Sort-Object
    )

    $currentMiddle = [int][Math]::Floor(
        $currentSorted.Count / 2
    )

    if (($currentSorted.Count % 2) -eq 0) {
        $currentMedian = (
            [double]$currentSorted[$currentMiddle - 1] +
            [double]$currentSorted[$currentMiddle]
        ) / 2
    }
    else {
        $currentMedian = [double]$currentSorted[$currentMiddle]
    }

    $rhythmDeviation = 0.0

    if ($baseline -gt 0) {

        $rhythmDeviation = [Math]::Round(
            (
                [Math]::Abs(
                    (($currentMedian - $baseline) / $baseline) * 100
                )
            ),
            2
        )
    }

    # -------------------------------------------------------------
    # Pattern classification.
    # -------------------------------------------------------------

    $patternType = 'IRREGULAR'

    if ($veryRegular) {
        $patternType = 'PERIODIC'
    }
    elseif ($regular) {
        $patternType = 'VARIABLE_PERIODIC'
    }
    else {

        $shortest = [double](
            ($intervals | Measure-Object -Minimum).Minimum
        )

        $largest = [double](
            ($intervals | Measure-Object -Maximum).Maximum
        )

        if (
            $sampleCount -ge 3 -and
            $shortest -gt 0 -and
            $largest -ge ($shortest * 5)
        ) {
            $patternType = 'BURST'
        }
    }

    # -------------------------------------------------------------
    # Pattern state.
    # -------------------------------------------------------------

    $state = 'LEARNING'

    if ($sampleCount -ge 5) {

        if ($rhythmDeviation -ge 30) {
            $state = 'CHANGING'
        }
        elseif (
            $patternType -in @(
                'PERIODIC',
                'VARIABLE_PERIODIC'
            )
        ) {
            $state = 'STABLE'
        }
        else {
            $state = 'VARIABLE'
        }
    }

    # -------------------------------------------------------------
    # Confidence.
    # -------------------------------------------------------------

    $sampleFactor = [Math]::Min(
        1.0,
        ($sampleCount / 5.0)
    )

    $consistencyFactor = [Math]::Max(
        0.0,
        (1.0 - $meanDeviation)
    )

    $confidence = [Math]::Round(
        ($sampleFactor * $consistencyFactor),
        2
    )

    return [ordered]@{

        type = $patternType
        state = $state
        confidence = $confidence
        sample_count = $sampleCount

        estimated_interval_seconds = $average

        baseline_interval_seconds = [Math]::Round(
            $baseline,
            2
        )

        deviation_percent = $rhythmDeviation
    }
}

function Get-FileActivityPatternSignature {

    param(
        [Parameter(Mandatory)]
        [System.Collections.IDictionary]$Pattern
    )

    $intervalValue = 'NULL'

    if ($null -ne $Pattern.estimated_interval_seconds) {

        $interval = [double]$Pattern.estimated_interval_seconds

        $intervalValue = [int](
            [Math]::Round($interval / 5.0) * 5
        )
    }

    return (
        "{0}|{1}|{2}" -f
        [string]$Pattern.type,
        [string]$Pattern.state,
        $intervalValue
    )
}

function Write-FileActivityObservation {

    param(
        [Parameter(Mandatory)]
        [string]$EventType,

        [Parameter(Mandatory)]
        [string]$SourcePath,

        [Parameter(Mandatory)]
        [string]$ChangeType,

        [Parameter(Mandatory)]
        [string]$Reason,

        [Parameter(Mandatory)]
        [hashtable]$ActivitySummary
    )

    $script:LastObservationWriteSucceeded = $false

    try {

        Write-Observation `
            -EventType $EventType `
            -SourcePath $SourcePath `
            -Category (
                Get-EventCategory $SourcePath
            ) `
            -ChangeType $ChangeType `
            -Reason $Reason `
            -ActivitySummary $ActivitySummary

        return [bool]$script:LastObservationWriteSucceeded
    }
    catch {

        Write-WorkerLog `
            "FILE_ACTIVITY_OBSERVATION_WRITE_FAILED path=$SourcePath event=$EventType error=$($_.Exception.Message)"

        return $false
    }
}

function Update-FileActivity {

    param(
        [Parameter(Mandatory)]
        [string]$Key,

        [Parameter(Mandatory)]
        [hashtable]$Item,

        [Parameter(Mandatory)]
        [hashtable]$PreviousItem
    )

    # -------------------------------------------------------------
    # Excluded paths.
    # -------------------------------------------------------------

    if (
        Test-ExcludedPath `
            -Path ([string]$Item.path)
    ) {

        if ($script:ActiveFileChanges.ContainsKey($Key)) {

            $script:ActiveFileChanges.Remove($Key)

            Save-ActiveFileChanges
        }

        return
    }

    $now = [DateTimeOffset]::UtcNow
    $nowText = $now.ToString('o')

    # -------------------------------------------------------------
    # First movement: create tracking state.
    # -------------------------------------------------------------

    if (
        -not $script:ActiveFileChanges.ContainsKey($Key)
    ) {

        $a = @{

            path = [string]$Item.path

            started_at = $nowText
            last_change_at = $nowText

            start_length = [long]$PreviousItem.length
            last_length = [long]$Item.length

            change_count = 1

            change_times = @($nowText)
            intervals = @()

            baseline_frequency_seconds = $null
            current_frequency_seconds = $null
            rhythm_deviation_percent = $null

            pattern_type = 'UNKNOWN'
            pattern_state = 'LEARNING'
            pattern_confidence = 0.0
            sample_count = 0

            last_pattern_change_at = $null

            first_event_reported_at = $null
            first_event_signature = ''

            report_state = 'PENDING'

            last_reported_at = $null
            last_reported_signature = ''

            event_types = @('FILE_MODIFIED')

            related_command_ids = @()
            related_group_id = $null
        }

        $script:ActiveFileChanges[$Key] = $a

        # Save tracking state before attempting the event write.
        Save-ActiveFileChanges

        # ---------------------------------------------------------
        # Immediate first-movement observation.
        # ---------------------------------------------------------

        $firstSummary = @{

            movement_class = 'SINGLE'

            pattern_status = 'LEARNING'

            first_observed_at = $nowText
            last_change_at = $nowText

            change_count = 1
            sample_count = 0

            previous_length = [long]$PreviousItem.length
            current_length = [long]$Item.length

            pattern_type = 'UNKNOWN'
            pattern_state = 'LEARNING'

            report_type = 'FIRST_MOVEMENT'
        }

        $written = Write-FileActivityObservation `
            -EventType 'FILE_MODIFIED' `
            -SourcePath ([string]$Item.path) `
            -ChangeType 'FIRST_MODIFICATION' `
            -Reason 'A file modification was detected for the first time. Activity tracking has started.' `
            -ActivitySummary $firstSummary

        if ($written) {

            $a.first_event_reported_at =
                [DateTimeOffset]::UtcNow.ToString('o')

            $a.first_event_signature =
                'FIRST_MOVEMENT|SINGLE'

            $a.report_state = 'TRACKING'
        }
        else {

            $a.report_state = 'PENDING'
        }

        Save-ActiveFileChanges

        return
    }

    # -------------------------------------------------------------
    # Existing tracked file.
    # -------------------------------------------------------------

    $a = $script:ActiveFileChanges[$Key]

    try {
        $lastChange = [DateTimeOffset]::Parse(
            [string]$a.last_change_at
        ).ToUniversalTime()
    }
    catch {
        $lastChange = $now
    }

    $interval = ($now - $lastChange).TotalSeconds

    if ($interval -gt 0) {

        $a.intervals = @(
            @($a.intervals) +
            @([double]$interval) |
                Select-Object -Last 8
        )
    }

    $a.change_times = @(
        @($a.change_times) +
        @($nowText) |
            Select-Object -Last 9
    )

    $a.path = [string]$Item.path
    $a.last_change_at = $nowText
    $a.last_length = [long]$Item.length

    $a.change_count = [int]$a.change_count + 1

    # -------------------------------------------------------------
    # Retry first event if its previous write failed.
    # -------------------------------------------------------------

    if (
        [string]::IsNullOrWhiteSpace(
            [string]$a.first_event_reported_at
        )
    ) {

        $firstSummary = @{

            movement_class = 'SINGLE'

            pattern_status = 'LEARNING'

            first_observed_at = [string]$a.started_at
            last_change_at = [string]$a.last_change_at

            change_count = [int]$a.change_count
            sample_count = [int]$a.intervals.Count

            current_length = [long]$a.last_length

            pattern_type = [string]$a.pattern_type
            pattern_state = [string]$a.pattern_state

            report_type = 'FIRST_MOVEMENT_RETRY'
        }

        $written = Write-FileActivityObservation `
            -EventType 'FILE_MODIFIED' `
            -SourcePath ([string]$a.path) `
            -ChangeType 'FIRST_MODIFICATION' `
            -Reason 'The initial file-movement observation is being retried because its previous write was not confirmed.' `
            -ActivitySummary $firstSummary

        if ($written) {

            $a.first_event_reported_at =
                [DateTimeOffset]::UtcNow.ToString('o')

            $a.first_event_signature =
                'FIRST_MOVEMENT|SINGLE'

            $a.report_state = 'TRACKING'
        }
        else {

            $a.report_state = 'PENDING'
        }
    }

    # -------------------------------------------------------------
    # Capture previous classification.
    # -------------------------------------------------------------

    $previousType = [string]$a.pattern_type
    $previousState = [string]$a.pattern_state

    # -------------------------------------------------------------
    # Calculate new pattern.
    # -------------------------------------------------------------

    $pattern = Get-FileActivityPattern -Activity $a

    $a.pattern_type = [string]$pattern.type
    $a.pattern_state = [string]$pattern.state

    $a.pattern_confidence = [double]$pattern.confidence
    $a.sample_count = [int]$pattern.sample_count

    $a.current_frequency_seconds =
        $pattern.estimated_interval_seconds

    $a.rhythm_deviation_percent =
        $pattern.deviation_percent

    # -------------------------------------------------------------
    # Establish baseline only after sufficient samples.
    # -------------------------------------------------------------

    if (
        $null -eq $a.baseline_frequency_seconds -and
        $pattern.sample_count -ge 5
    ) {

        $a.baseline_frequency_seconds =
            $pattern.estimated_interval_seconds
    }

    # -------------------------------------------------------------
    # Determine whether a pattern observation is required.
    # -------------------------------------------------------------

    $shouldReportPattern = $false
    $reportType = ''

    $previousSignature = [string]$a.last_reported_signature

    $oldType = ''
    $oldState = ''
    $oldInterval = $null

    if ($pattern.sample_count -ge 5) {

        if (
            [string]::IsNullOrWhiteSpace(
                $previousSignature
            )
        ) {

            $shouldReportPattern = $true
            $reportType = 'INITIAL_PATTERN'
        }
        else {

            $parts = $previousSignature -split '\|'
            if ($parts.Count -ge 2) {
                $oldType = [string]$parts[0]
                $oldState = [string]$parts[1]
            }

            if (
                $parts.Count -ge 3 -and
                $parts[2] -match '^\d+(\.\d+)?$'
            ) {
                $oldInterval = [double]$parts[2]
            }

            # -----------------------------------------------------
            # Pattern type changed.
            # -----------------------------------------------------

            if (
                $oldType -ne [string]$pattern.type
            ) {

                $shouldReportPattern = $true
            }

            # -----------------------------------------------------
            # Pattern state changed.
            # -----------------------------------------------------

            if (
                $oldState -ne [string]$pattern.state
            ) {

                $shouldReportPattern = $true
            }

            # -----------------------------------------------------
            # Frequency changed materially.
            # -----------------------------------------------------

            if (
                $null -ne $oldInterval -and
                $null -ne $pattern.estimated_interval_seconds -and
                $oldInterval -gt 0
            ) {

                $newInterval = [double]$pattern.estimated_interval_seconds

                $frequencyDelta = [Math]::Abs(
                    (($newInterval - $oldInterval) / $oldInterval) * 100
                )

                if ($frequencyDelta -ge 30) {
                    $shouldReportPattern = $true
                }
            }

            if ($shouldReportPattern) {
                $reportType = 'PATTERN_CHANGED'
            }
        }
    }

    # -------------------------------------------------------------
    # Write initial pattern or meaningful pattern transition.
    # -------------------------------------------------------------

    if ($shouldReportPattern) {

        $signature = Get-FileActivityPatternSignature `
            -Pattern $pattern

        $reason = if ($reportType -eq 'INITIAL_PATTERN') {

            'Repeated file activity reached the minimum evidence threshold and its activity rhythm has been classified.'

        }
        else {

            'The established file activity rhythm changed materially and requires reclassification.'
        }

        $summary = @{

            first_observed_at = [string]$a.started_at
            last_change_at = [string]$a.last_change_at

            change_count = [int]$a.change_count
            sample_count = [int]$pattern.sample_count

            pattern_type = [string]$pattern.type
            pattern_state = [string]$pattern.state

            confidence = [double]$pattern.confidence

            report_type = $reportType
       }

       if ($null -ne $pattern.estimated_interval_seconds) {
           $summary['estimated_frequency_seconds'] =
               [double]$pattern.estimated_interval_seconds
       }

       if ($null -ne $a.baseline_frequency_seconds) {
           $summary['baseline_frequency_seconds'] =
               [double]$a.baseline_frequency_seconds
       }

       if ($null -ne $pattern.deviation_percent) {
           $summary['rhythm_deviation_percent'] =
               [double]$pattern.deviation_percent
       }

       if ($reportType -eq 'PATTERN_CHANGED') {

           if (-not [string]::IsNullOrWhiteSpace($oldType)) {
               $summary['previous_pattern_type'] = $oldType
           }

           if (-not [string]::IsNullOrWhiteSpace($oldState)) {
               $summary['previous_pattern_state'] = $oldState
           }
        }

        $a.report_state = 'REPORTING'

        Save-ActiveFileChanges

        $written = Write-FileActivityObservation `
            -EventType 'FILE_ACTIVITY_PATTERN' `
            -SourcePath ([string]$a.path) `
            -ChangeType 'REPEATED_MODIFICATION' `
            -Reason $reason `
            -ActivitySummary $summary

        if ($written) {

            $a.report_state = 'REPORTED'

            $a.last_reported_at =
                [DateTimeOffset]::UtcNow.ToString('o')

            $a.last_reported_signature = $signature

            $a.last_pattern_change_at =
                [DateTimeOffset]::UtcNow.ToString('o')

            $a.event_types = @(
                @($a.event_types) +
                @('FILE_ACTIVITY_PATTERN') |
                    Select-Object -Unique
            )
        }
        else {

            $a.report_state = 'PENDING'
        }
    }
    elseif (
        [string]::IsNullOrWhiteSpace(
            [string]$a.first_event_reported_at
        )
    ) {

        $a.report_state = 'PENDING'
    }
    else {

        $a.report_state = 'TRACKING'
    }

    # -------------------------------------------------------------
    # Persist current activity state.
    # -------------------------------------------------------------

    Save-ActiveFileChanges
}

# ---------------------------------------------------------------------
# 6. Append-only line collection (disabled as an event source)
# ---------------------------------------------------------------------

function Get-SafeUtf8PrefixLength {
    param(
        [Parameter(Mandatory)][byte[]]$Bytes,
        [Parameter(Mandatory)][int]$Count
    )

    if ($Count -le 0) { return 0 }
    $start = $Count - 1
    while ($start -ge 0 -and (($Bytes[$start] -band 0xC0) -eq 0x80)) {
        $start--
    }
    if ($start -lt 0) { return 0 }

    $lead = [int]$Bytes[$start]
    $expected = 1
    if ($lead -ge 0xC2 -and $lead -le 0xDF) { $expected = 2 }
    elseif ($lead -ge 0xE0 -and $lead -le 0xEF) { $expected = 3 }
    elseif ($lead -ge 0xF0 -and $lead -le 0xF4) { $expected = 4 }

    $availableFromLead = $Count - $start
    if ($availableFromLead -lt $expected) {
        return $start
    }
    return $Count
}

function Read-AppendedLines {
    param(
        [Parameter(Mandatory)][string]$Path,
        [Parameter(Mandatory)][hashtable]$Cursor
    )
    if (Test-ExcludedPath -Path $Path) {
        return [pscustomobject]@{ LinesRead = 0; CriticalLines = 0; BytesRead = 0 }
    }

    $fileInfo = Get-Item -LiteralPath $Path -Force -ErrorAction Stop
    $length = [long]$fileInfo.Length
    $cursorOffset = [long]$Cursor.offset

    # A shorter file is a new generation. Re-read its current contents as new
    # generation data; the event makes this explicit to downstream analysis.
    if ($length -lt $cursorOffset) {
        $Cursor.offset = [long]0
        $Cursor.pending = ''
        $Cursor.line_number = [long]0
        $Cursor.generation = [int]$Cursor.generation + 1
        $prefix = Get-FilePrefixInfo -Path $Path
        $Cursor.prefix_length = [int]$prefix.prefix_length
        $Cursor.prefix_hash = [string]$prefix.prefix_hash

        Write-Observation `
            -EventType 'SOURCE_TRUNCATED' `
            -SourcePath $Path `
            -Category (Get-EventCategory $Path) `
            -ChangeType 'RESET' `
            -Reason 'File size decreased; cursor reset for a new generation.'
        $cursorOffset = 0
    }
    elseif ([int]$Cursor.prefix_length -gt 0 -and $length -ge [long]$Cursor.prefix_length) {
        # Compare only the original prefix length. Appends to files initially
        # shorter than 4 KB therefore do not look like rewrites.
        $currentPrefix = Get-FilePrefixInfo -Path $Path
        if ([int]$Cursor.prefix_length -le [int]$currentPrefix.prefix_length) {
            $prefixToCompare = [int]$Cursor.prefix_length
            $streamCheck = $null
            try {
                $streamCheck = New-Object System.IO.FileStream(
                    $Path,
                    [System.IO.FileMode]::Open,
                    [System.IO.FileAccess]::Read,
                    [System.IO.FileShare]::ReadWrite
                )
                $checkBytes = New-Object byte[] $prefixToCompare
                $checkRead = $streamCheck.Read($checkBytes, 0, $prefixToCompare)
                if ($checkRead -eq $prefixToCompare) {
                    $sha = [System.Security.Cryptography.SHA256]::Create()
                    try {
                        $checkHash = ([BitConverter]::ToString($sha.ComputeHash($checkBytes))).Replace('-', '').ToLowerInvariant()
                    }
                    finally { $sha.Dispose() }

                    if ($checkHash -ne [string]$Cursor.prefix_hash) {
                        $Cursor.offset = [long]0
                        $Cursor.pending = ''
                        $Cursor.generation = [int]$Cursor.generation + 1
                        $Cursor.line_number = [long]0
                        $Cursor.prefix_length = [int]$currentPrefix.prefix_length
                        $Cursor.prefix_hash = [string]$currentPrefix.prefix_hash

                        Write-Observation `
                            -EventType 'SOURCE_REWRITTEN' `
                            -SourcePath $Path `
                            -Category (Get-EventCategory $Path) `
                            -ChangeType 'NEW_GENERATION' `
                            -Reason 'Existing file prefix changed; current generation will be read from the beginning.'
                        $cursorOffset = 0
                    }
                }
            }
            finally {
                if ($null -ne $streamCheck) { $streamCheck.Dispose() }
            }
        }
    }

    $stream = $null
    try {
        $newText = ''
        if ($length -gt [long]$Cursor.offset) {
            $stream = New-Object System.IO.FileStream(
                $Path,
                [System.IO.FileMode]::Open,
                [System.IO.FileAccess]::Read,
                [System.IO.FileShare]::ReadWrite
            )

            $stream.Seek([long]$Cursor.offset, [System.IO.SeekOrigin]::Begin) | Out-Null
            $available = [Math]::Min(
                [long]($stream.Length - [long]$Cursor.offset),
                [long]$MaxTextBytes
            )
            if ($available -gt 0) {
                $bytes = New-Object byte[] ([int]$available)
                $read = $stream.Read($bytes, 0, $bytes.Length)
                if ($read -gt 0) {
                    $safeRead = Get-SafeUtf8PrefixLength -Bytes $bytes -Count $read
                    if ($safeRead -lt $read -and ($stream.Length - [long]$Cursor.offset) -le $read) {
                        Write-WorkerErrorOnce `
                            -Key "UTF8:PARTIAL:$Path" `
                            -Message "Text read ended inside a UTF-8 character; retaining the incomplete bytes for the next cycle: $Path"
                    }
                    if ($safeRead -gt 0) {
                        $actualBytes = New-Object byte[] $safeRead
                        [Array]::Copy($bytes, $actualBytes, $safeRead)
                        $newText = [System.Text.Encoding]::UTF8.GetString($actualBytes)
                        $Cursor.offset = [long]$Cursor.offset + $safeRead
                    }
                }
            }
        }

        $combined = [string]$Cursor.pending + $newText
        if ([string]::IsNullOrEmpty($combined)) { return }

        $parts = [regex]::Split($combined, "\r\n|\n|\r")
        $hasTerminator = $combined.EndsWith("`n") -or $combined.EndsWith("`r")

        if ($hasTerminator) {
            $completeLines = @()
            if ($parts.Length -gt 1) {
                $completeLines = @($parts[0..($parts.Length - 2)])
            }
            $tail = ''
        }
        else {
            $tail = [string]$parts[$parts.Length - 1]
            if ($parts.Length -gt 1) {
                $completeLines = @($parts[0..($parts.Length - 2)])
            }
            else {
                $completeLines = @()
            }
        }

        $targetProcessCount = [Math]::Min([int]$MaxLinesPerFilePerCycle, [int]$completeLines.Count)
        $processCount = 0
        for ($i = 0; $i -lt $targetProcessCount; $i++) {
            $line = [string]$completeLines[$i]
            $nextLineNumber = [long]$Cursor.line_number + 1

            # Best-effort redaction before persisting any line content.
            $safeLine = $line -replace `
                '(?i)(authorization\s*[:=]\s*bearer\s+)[^\s,;"]+', `
                '$1[REDACTED]'
            $safeLine = $safeLine -replace `
                '(?i)((?:api[_-]?key|access[_-]?token|refresh[_-]?token|password|client_secret)\s*["'' ]?\s*[:=]\s*["'' ]?)[^"''\s,;}{]+', `
                '$1[REDACTED]'
            if ($safeLine.Length -gt 2000) {
                $safeLine = $safeLine.Substring(0, 2000) + '…[TRUNCATED]'
            }

            # Do not emit one journal row per appended line. File-level activity
            # is aggregated and emitted once the file becomes quiet.
            $Cursor.line_number = $nextLineNumber
            $script:Counts.LinesObserved++
            $processCount++
        }

        # Preserve all unprocessed complete lines plus the final partial line.
        # This is durable in state.json, so the per-cycle cap never discards data.
        $remaining = @()
        if ($processCount -lt $completeLines.Count) {
            $remaining = @($completeLines[$processCount..($completeLines.Count - 1)])
        }

        if ($remaining.Count -gt 0) {
            $Cursor.pending = [string]::Join("`n", [string[]]$remaining)
            if (-not [string]::IsNullOrEmpty($tail)) {
                $Cursor.pending += "`n" + $tail
            }
            elseif ($hasTerminator) {
                $Cursor.pending += "`n"
            }
        }
        else {
            $Cursor.pending = [string]$tail
        }
    }
    finally {
        if ($null -ne $stream) { $stream.Dispose() }
    }
}

# ---------------------------------------------------------------------
# 6.1. State persistence and restart recovery
# ---------------------------------------------------------------------

function Save-State {
    param(
        [Parameter(Mandatory)][hashtable]$Snapshot,
        [Parameter(Mandatory)][hashtable]$Cursors
    )

    $files = foreach ($key in $Snapshot.Keys) {
        [ordered]@{
            key = $key
            path = $Snapshot[$key].path
            length = $Snapshot[$key].length
            ticks = $Snapshot[$key].ticks
        }
    }

    $cursorItems = foreach ($key in $Cursors.Keys) {
        [ordered]@{
            key = $key
            offset = $Cursors[$key].offset
            pending = $Cursors[$key].pending
            line_number = $Cursors[$key].line_number
            generation = $Cursors[$key].generation
            prefix_length = if ($Cursors[$key].ContainsKey('prefix_length')) { $Cursors[$key].prefix_length } else { 0 }
            prefix_hash = if ($Cursors[$key].ContainsKey('prefix_hash')) { $Cursors[$key].prefix_hash } else { '' }
        }
    }

    $document = [ordered]@{
        schema_version = $SchemaVersion
        updated_at = [DateTimeOffset]::UtcNow.ToString('o')
        component = $Component
        runtime_root = $RuntimeRoot
        file_count = $Snapshot.Count
        files = @($files)
        cursors = @($cursorItems)
    }

    $temporaryPath = "$StatePath.tmp"
    $backupPath = "$StatePath.bak"

    $json = ConvertTo-Json -InputObject $document -Depth 10
    [System.IO.File]::WriteAllText($temporaryPath, $json, $script:Utf8NoBom)

    if (Test-Path -LiteralPath $StatePath -PathType Leaf) {
        try {
            [System.IO.File]::Replace(
                $temporaryPath, $StatePath, $backupPath, $true
            )
        }
        catch {
            Move-Item -LiteralPath $temporaryPath -Destination $StatePath -Force
        }
    }
    else {
        Move-Item -LiteralPath $temporaryPath -Destination $StatePath -Force
    }
}

function Import-State {
    foreach ($candidate in @($StatePath, "$StatePath.bak")) {
        if (-not (Test-Path -LiteralPath $candidate -PathType Leaf)) {
            continue
        }

        try {
            $document = Get-Content -LiteralPath $candidate -Raw |
                ConvertFrom-Json

            $snapshot = @{}
            $cursors = @{}

            foreach ($item in $document.files) {
                if (-not $item.key -or -not $item.path) { continue }

                $snapshot[[string]$item.key] = @{
                    path = [string]$item.path
                    length = [long]$item.length
                    ticks = [long]$item.ticks
                }
            }

            foreach ($cursor in $document.cursors) {
                if (-not $cursor.key) { continue }

                $cursorKey = [string]$cursor.key
                $cursors[$cursorKey] = @{
                    offset = [long]$cursor.offset
                    pending = [string]$cursor.pending
                    line_number = [long]$cursor.line_number
                    generation = [int]$cursor.generation
                    prefix_length = if ($cursor.PSObject.Properties['prefix_length']) { [int]$cursor.prefix_length } else { 0 }
                    prefix_hash = if ($cursor.PSObject.Properties['prefix_hash']) { [string]$cursor.prefix_hash } else { '' }
                }

                # Migrate pre-1.1.0 cursors to physical line numbers. Old
                # versions counted only emitted non-empty lines.
                if ([string]$document.schema_version -ne $SchemaVersion -and $snapshot.ContainsKey($cursorKey)) {
                    try {
                        $cursors[$cursorKey].line_number = Get-ExistingLineCount `
                            -Path ([string]$snapshot[$cursorKey].path) `
                            -Offset ([long]$cursors[$cursorKey].offset)
                    }
                    catch {
                        Write-WorkerErrorOnce `
                            -Key "CURSOR:LINENUMBER:$cursorKey" `
                            -Message "Could not migrate absolute line numbering for $($snapshot[$cursorKey].path)."
                    }
                }
            }

            Write-WorkerLog "Restored state from $candidate; tracked=$($snapshot.Count), cursors=$($cursors.Count)."

            return @{
                Snapshot = $snapshot
                Cursors = $cursors
            }
        }
        catch {
            Write-WorkerErrorOnce `
                -Key "STATE:READ:$candidate" `
                -Message "State recovery failed for $candidate."
        }
    }

    return $null
}

# ---------------------------------------------------------------------
# 7. Downstream processor hand-off
# ---------------------------------------------------------------------

function Register-ProcessorWork {
    $now = [DateTime]::UtcNow
    $script:LastObservationUtc = $now

    if (-not $script:ProcessorLaunchPending) {
        # New actionable work starts a fresh retry budget.
        $script:ProcessorPendingSinceUtc = $now
        $script:ProcessorRetryCount = 0
        $script:ProcessorRetryAfterUtc = $null
    }

    $script:ProcessorLaunchPending = $true
}

function Schedule-ProcessorRetry {
    param([Parameter(Mandatory)][string]$Reason)

    if ($script:ProcessorRetryCount -ge $ProcessorMaxRetries) {
        $script:ProcessorLaunchPending = $false
        $script:ProcessorPendingSinceUtc = $null
        $script:ProcessorRetryAfterUtc = $null
        Write-WorkerErrorOnce -Key 'PROCESSOR:RETRY_EXHAUSTED' -Message (
            "Downstream processor retry budget exhausted after $($script:ProcessorRetryCount) retries. " +
            "Reason=$Reason. Waiting for new actionable evidence."
        )
        return
    }

    $script:ProcessorRetryCount++
    $delay = [Math]::Min(
        300,
        [int]($ProcessorMinIntervalSeconds * [Math]::Pow(2, ($script:ProcessorRetryCount - 1)))
    )
    $now = [DateTime]::UtcNow
    $script:ProcessorLaunchPending = $true
    $script:ProcessorPendingSinceUtc = $now
    $script:LastObservationUtc = $now.AddSeconds(-$ProcessorQuietSeconds)
    $script:LastProcessorLaunchUtc = $now
    $script:ProcessorRetryAfterUtc = $now.AddSeconds($delay)

    Write-WorkerLog -Level WARN -Message (
        "PROCESSOR_RETRY scheduled retry=$($script:ProcessorRetryCount)/$ProcessorMaxRetries " +
        "delay_seconds=$delay reason=$Reason"
    )
}

function Test-ProcessorAlreadyRunning {
    # Protect against a processor left running by an older observer instance.
    try {
        $processes = @(Get-CimInstance -ClassName Win32_Process `
            -Filter "Name='powershell.exe' OR Name='pwsh.exe'" -ErrorAction Stop)

        foreach ($candidate in $processes) {
            if ([int]$candidate.ProcessId -eq $PID) { continue }
            $commandLine = [string]$candidate.CommandLine
            if (-not [string]::IsNullOrWhiteSpace($commandLine) -and
                $commandLine.IndexOf([string]$ProcessorPath, [System.StringComparison]::OrdinalIgnoreCase) -ge 0) {
                Write-WorkerErrorOnce -Key 'PROCESSOR:ALREADY_RUNNING' -Message (
                    "Downstream processor already active in PID $($candidate.ProcessId); " +
                    "deferring launch to prevent concurrent duplicate workers."
                )
                return $true
            }
        }

        return $false
    }
    catch {
        # Fail closed: never risk a duplicate launch if process inspection fails.
        Write-WorkerErrorOnce -Key 'PROCESSOR:PROCESS_SCAN' -Message (
            "Cannot verify whether downstream processor is already active; launch deferred. " +
            $_.Exception.Message
        )
        return $true
    }
}

function Invoke-DownstreamProcessorIfDue {
    if ($DisableProcessorLaunch) { return }

    $now = [DateTime]::UtcNow

    if ($null -ne $script:ProcessorProcess) {
        try {
            if (-not $script:ProcessorProcess.HasExited) { return }

            $processorExitCode = [int]$script:ProcessorProcess.ExitCode
            if ($processorExitCode -ne 0) {
                Schedule-ProcessorRetry -Reason "exit_code=$processorExitCode"
            } else {
                $script:ProcessorRetryCount = 0
                $script:ProcessorRetryAfterUtc = $null
                Write-WorkerLog "PROCESSOR_EXITED exit_code=0"
            }
        }
        catch {
            # If process state cannot be queried, do not risk a duplicate launch.
            return
        }

        $script:ProcessorProcess = $null
        $now = [DateTime]::UtcNow
        if (-not $script:ProcessorLaunchPending) { return }
    }

    # A completed process may need no further work; never launch without a
    # pending actionable event or an explicitly scheduled retry.
    if (-not $script:ProcessorLaunchPending) { return }

    if ($null -ne $script:ProcessorRetryAfterUtc -and
        $now -lt $script:ProcessorRetryAfterUtc) {
        return
    }

    if (-not (Test-Path -LiteralPath $ProcessorPath -PathType Leaf)) {
        Write-WorkerErrorOnce -Key 'PROCESSOR:MISSING' -Message (
            "Downstream processor not found: $ProcessorPath. Observations remain journaled."
        )
        return
    }

    $quietFor = if ($null -ne $script:LastObservationUtc) {
        ($now - $script:LastObservationUtc).TotalSeconds
    } else { 0 }

    $pendingFor = if ($null -ne $script:ProcessorPendingSinceUtc) {
        ($now - $script:ProcessorPendingSinceUtc).TotalSeconds
    } else { 0 }

    $sinceLaunch = ($now - $script:LastProcessorLaunchUtc).TotalSeconds
    if ((($quietFor -lt $ProcessorQuietSeconds) -and
         ($pendingFor -lt $ProcessorMaxWaitSeconds)) -or
        ($sinceLaunch -lt $ProcessorMinIntervalSeconds)) {
        return
    }

    if (Test-ProcessorAlreadyRunning) { return }

    $powerShell = Join-Path $PSHOME 'powershell.exe'
    $arguments = @(
        '-NoProfile', '-NonInteractive', '-ExecutionPolicy', 'Bypass',
        '-File', ('"{0}"' -f $ProcessorPath)
    )

    foreach ($argument in $ProcessorArguments) {
        $escaped = ([string]$argument).Replace('"', '\"')
        $arguments += ('"{0}"' -f $escaped)
    }

    try {
        $process = Start-Process -FilePath $powerShell `
            -ArgumentList $arguments -PassThru -WindowStyle Hidden -ErrorAction Stop

        $script:ProcessorProcess = $process
        $script:LastProcessorLaunchUtc = $now
        $script:ProcessorLaunchPending = $false
        $script:ProcessorPendingSinceUtc = $null
        $script:ProcessorRetryAfterUtc = $null

        Write-WorkerLog "PROCESSOR_LAUNCHED pid=$($process.Id) path=$ProcessorPath"
        Write-Host "[$Component] Downstream processor launched (PID $($process.Id))."
    }
    catch {
        Schedule-ProcessorRetry -Reason "launch_error=$($_.Exception.Message)"
    }
}

# ---------------------------------------------------------------------
# 7.1. Standalone execution
# ---------------------------------------------------------------------

try {
    try {
        $script:LockStream = [System.IO.File]::Open(
            $LockPath,
            [System.IO.FileMode]::OpenOrCreate,
            [System.IO.FileAccess]::ReadWrite,
            [System.IO.FileShare]::None
        )
    }
    catch {
        throw 'Another runtime observer instance may already be active.'
    }

    Import-ObserverExclusionContract | Out-Null
    Write-WorkerLog "START version=$WorkerVersion root=$RuntimeRoot poll_seconds=$PollSeconds"
    Write-WorkerLog "EXCLUSION_CONTRACT_LOADED path=$contractPath"
    if ($DisableProcessorLaunch) {
        Write-WorkerLog "PROCESSOR_HANDOFF=DISABLED"
    } else {
        Write-WorkerLog "PROCESSOR_PATH=$ProcessorPath quiet_seconds=$ProcessorQuietSeconds max_wait_seconds=$ProcessorMaxWaitSeconds min_interval_seconds=$ProcessorMinIntervalSeconds max_retries=$ProcessorMaxRetries trigger_policy=explicit_critical_signals_only"
    }

    Write-Host "[$Component] Started."
    Write-Host "[$Component] Poll interval: $PollSeconds seconds."
    if (-not $DisableProcessorLaunch) {
        Write-Host "[$Component] Processor: $ProcessorPath"
        Write-Host "[$Component] Processor trigger: quiet=$ProcessorQuietSeconds s; max_wait=$ProcessorMaxWaitSeconds s."
    }
    Write-Host "[$Component] Stop with Ctrl+C."

    $restored = Import-State
    Import-ActiveFileChanges
    $snapshot = Get-LiveSnapshot
    $cursors = @{}

    if ($null -ne $restored) {
        $previous = $restored.Snapshot
        $cursors = $restored.Cursors

        # Migrate older cursor records without prefix signatures. Establish a
        # signature at the saved offset; do not replay their historical bytes.
        foreach ($cursorKey in @($cursors.Keys)) {
            $cursor = $cursors[$cursorKey]
            if (-not $snapshot.ContainsKey($cursorKey)) { continue }
            $cursorPath = [string]$snapshot[$cursorKey].path
            if (-not $cursor.ContainsKey('prefix_hash') -or [string]::IsNullOrEmpty([string]$cursor.prefix_hash)) {
                try {
                    $prefix = Get-FilePrefixInfo -Path $cursorPath
                    $cursor.prefix_length = [int]$prefix.prefix_length
                    $cursor.prefix_hash = [string]$prefix.prefix_hash
                }
                catch {
                    Write-WorkerErrorOnce -Key "CURSOR:MIGRATE:$cursorKey" -Message "Could not initialize rewrite signature for $cursorPath."
                }
            }
        }

        # Reconcile filesystem changes while the worker was offline.
        foreach ($key in $snapshot.Keys) {
            $item = $snapshot[$key]

            if (-not $previous.ContainsKey($key)) {
                $script:Counts.FilesCreated++
                Write-Observation `
                    -EventType 'FILE_CREATED' `
                    -SourcePath $item.path `
                    -Category (Get-EventCategory $item.path) `
                    -ChangeType 'CREATED'

                # Files created while the observer was offline are still new
                # evidence; initialize their text cursor at byte zero.
                if ((Test-TextFile -Path $item.path -Length $item.length) -and
                    -not $cursors.ContainsKey($key)) {
                    $prefix = Get-FilePrefixInfo -Path $item.path
                    $cursors[$key] = @{
                        offset = [long]0
                        pending = ''
                        line_number = [long]0
                        generation = 1
                        prefix_length = [int]$prefix.prefix_length
                        prefix_hash = [string]$prefix.prefix_hash
                    }
                }
            }
            elseif (($previous[$key].length -ne $item.length) -or
                    ($previous[$key].ticks -ne $item.ticks)) {
                $script:Counts.FilesChanged++
                Update-FileActivity -Key $key -Item $item -PreviousItem $previous[$key]
            }
        }

        foreach ($key in $previous.Keys) {
            if (-not $snapshot.ContainsKey($key)) {
                $old = $previous[$key]
                if (Test-ExcludedPath -Path ([string]$old.path)) {
                    if ($cursors.ContainsKey($key)) { $cursors.Remove($key) }
                    continue
                }
                $script:Counts.FilesRemoved++
                Write-Observation `
                    -EventType 'FILE_DELETED_OR_MOVED' `
                    -SourcePath $old.path `
                    -Category (Get-EventCategory $old.path) `
                    -ChangeType 'DELETED_OR_MOVED'
            }
        }

        Write-WorkerLog "Recovery reconciliation complete."
    }
    else {
        # First run creates a baseline without reporting all existing files.
        $previous = $snapshot
        Write-WorkerLog "Initial baseline established; files=$($snapshot.Count)."
    }

    # Initialize cursors at EOF for existing text files. The worker
    # reports new lines from this point forward, not historical content.
    foreach ($key in $snapshot.Keys) {
        $item = $snapshot[$key]

        if (-not (Test-TextFile -Path $item.path -Length $item.length)) {
            continue
        }

        if (-not $cursors.ContainsKey($key)) {
            $cursors[$key] = New-TextCursorAtEnd -Path $item.path -Length ([long]$item.length)
        }
    }

    Save-State -Snapshot $snapshot -Cursors $cursors

    while (-not $script:Stopped) {
        Start-Sleep -Seconds $PollSeconds

        try {
            $current = Get-LiveSnapshot

            foreach ($key in $current.Keys) {
                $item = $current[$key]
                $isNew = -not $previous.ContainsKey($key)

                if ($isNew) {
                    $script:Counts.FilesCreated++
                    Write-Observation `
                        -EventType 'FILE_CREATED' `
                        -SourcePath $item.path `
                        -Category (Get-EventCategory $item.path) `
                        -ChangeType 'CREATED'

                    # A newly discovered file is new evidence: read from byte zero.
                    # An unfinished final line remains pending until its terminator arrives.
                    if (Test-TextFile -Path $item.path -Length $item.length) {
                        if (-not $cursors.ContainsKey($key)) {
                            $prefix = Get-FilePrefixInfo -Path $item.path

$prefixLength = 0
$prefixHash = ''

if ($null -ne $prefix) {
    if ($prefix.PSObject.Properties.Name -contains 'prefix_length') {
        $prefixLength = [int]$prefix.prefix_length
    }

    if ($prefix.PSObject.Properties.Name -contains 'prefix_hash') {
        $prefixHash = [string]$prefix.prefix_hash
    }
}

$cursors[$key] = @{
    offset = [long]0
    pending = ''
    line_number = [long]0
    generation = 1
    prefix_length = $prefixLength
    prefix_hash = $prefixHash
}
                        }
                    }
                }
                elseif (($previous[$key].length -ne $item.length) -or
                        ($previous[$key].ticks -ne $item.ticks)) {
                    $script:Counts.FilesChanged++
                    Update-FileActivity -Key $key -Item $item -PreviousItem $previous[$key]
                }
            }

            foreach ($key in $previous.Keys) {
                if (-not $current.ContainsKey($key)) {
                    $old = $previous[$key]
                    if (Test-ExcludedPath -Path ([string]$old.path)) {
                        if ($cursors.ContainsKey($key)) { $cursors.Remove($key) }
                        continue
                    }
                    $script:Counts.FilesRemoved++

                    Write-Observation `
                        -EventType 'FILE_DELETED_OR_MOVED' `
                        -SourcePath $old.path `
                        -Category (Get-EventCategory $old.path) `
                        -ChangeType 'DELETED_OR_MOVED'

                    $cursors.Remove($key)
                }
            }

            Save-State -Snapshot $current -Cursors $cursors
            $previous = $current
            Invoke-DownstreamProcessorIfDue

            # Periodic operational summary; no per-cycle console chatter.
            if (($script:Counts.EventsWritten % 100) -eq 0 -and
                $script:Counts.EventsWritten -gt 0) {

                Write-WorkerLog (
                    "SUMMARY events=$($script:Counts.EventsWritten) " +
                    "lines=$($script:Counts.LinesObserved) " +
                    "suppressed=$($script:Counts.EventsSuppressed) " +
                    "errors=$($script:Counts.Errors)"
                )
            }
        }
        catch {

    $errorMessage =
        $_.Exception.Message

    $errorLocation =
        $_.InvocationInfo.PositionMessage

    Write-WorkerErrorOnce `
        -Key 'CYCLE:UNHANDLED' `
        -Message (
            "Observation cycle failed; retrying. " +
            "Error=$errorMessage " +
            "Location=$errorLocation"
           )
        }
    }
}
catch {
    Write-WorkerLog -Level ERROR -Message "FATAL: $($_.Exception.Message)"
    [Console]::Error.WriteLine("[$Component][FATAL] $($_.Exception.Message)")
    exit 1
}
finally {
    if ($null -ne $script:LockStream) {
        $script:LockStream.Dispose()
        $script:LockStream = $null
    }

    Write-WorkerLog (
        "STOP events=$($script:Counts.EventsWritten) " +
        "lines=$($script:Counts.LinesObserved) " +
        "errors=$($script:Counts.Errors)"
    )
}