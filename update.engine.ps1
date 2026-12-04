
# =========================================================
# ELMIDOR NEXUS â€” UPDATE ENGINE
# RESPONSIBILITIES
# =========================================================

$ErrorActionPreference = 'Stop'
$Utf8NoBom = New-Object System.Text.UTF8Encoding($false)
$ScriptVersion = '1.0.0'
$WorkerName    = 'update.engine'

# =========================================================
# ENGINE CONFIG
# =========================================================

$PollSeconds         = 2
$SurfaceRescanSeconds = 300
$SurfaceDebounceSeconds = 3
$SurfaceMinimumScanIntervalSeconds = 15
$script:LastSurfaceScan = [datetime]::MinValue
$script:SurfaceDirty = $false
$script:LastSurfaceEventUtc = [datetime]::MinValue
$script:LastSurfaceScanReason = "INITIAL"

# =========================================================
# CONTEXT
# =========================================================

if ([string]::IsNullOrWhiteSpace($env:NEXUS_CONTEXT_PATH)) {
    throw "NEXUS_CONTEXT_PATH_MISSING"
}

if (!(Test-Path -LiteralPath $env:NEXUS_CONTEXT_PATH -PathType Leaf)) {
    throw "NEXUS_CONTEXT_NOT_FOUND"
}

try {
    $Context = Get-Content `
        -LiteralPath $env:NEXUS_CONTEXT_PATH `
        -Raw `
        -Encoding UTF8 |
        ConvertFrom-Json
}
catch {
    throw "NEXUS_CONTEXT_INVALID"
}

$Root = [string]$Context.PATHS.ROOT

if (
    [string]::IsNullOrWhiteSpace($Root) -or
    !(Test-Path -LiteralPath $Root -PathType Container)
) {
    throw "RUNTIME_ROOT_INVALID"
}

$Root = (Get-Item -LiteralPath $Root).FullName

# =========================================================
# PATHS
# =========================================================

$Downloads   = Join-Path $Root "RUNTIME\TEMP\downloads"
$Cache       = Join-Path $Root "RUNTIME\CACHES"
$Staging     = Join-Path $Cache "staging"
$Backups     = Join-Path $Cache "backups"

$SurfaceBackupDir = Join-Path $Backups "runtime-surface"
$SurfaceDir  = Join-Path $Root "NEXUS\SCHEMAS\runtime"
$SurfaceFile = Join-Path $SurfaceDir "runtime.surface.json"

$LogDir      = Join-Path $Root "RUNTIME\LOGS"
$LogFile     = Join-Path $LogDir "update.log"

$CurrentScript = [IO.Path]::GetFullPath(
    $MyInvocation.MyCommand.Path
)

# =========================================================
# DIRECTORY INITIALIZATION
# =========================================================

foreach ($Directory in @(
    $Downloads, $Cache, $Staging, $Backups,
    $SurfaceBackupDir, $SurfaceDir, $LogDir
)) {
    if (!(Test-Path -LiteralPath $Directory)) {
        New-Item `
            -ItemType Directory `
            -Path $Directory `
            -Force |
            Out-Null
    }
}

# =========================================================
# LOGGING
# =========================================================

function Write-Log {
    param(
        [string]$Level,
        [string]$Message
    )

    $Timestamp = Get-Date -Format "yyyy-MM-ddTHH:mm:ss.fffK"

    $Line = "[{0}][UPDATE][{1}] {2}" -f `
        $Timestamp,
        $Level.ToUpper(),
        $Message

    Add-Content `
        -LiteralPath $LogFile `
        -Value $Line `
        -Encoding UTF8

    Write-Host $Line
}

# =========================================================
# ENGINE READY
# =========================================================

Write-Log `
    "START" `
    "UPDATE_ENGINE_ONLINE Version=$script:ScriptVersion"

# =========================================================
# ATOMIC RUNTIME SURFACE WRITE
# Windows PowerShell 5.1
# =========================================================

function Write-RuntimeSurfaceAtomic {

    param(
        [Parameter(Mandatory = $true)]
        [object]$Document
    )

    $SurfaceDirectory = [IO.Path]::GetFullPath($SurfaceDir)
    $DestinationPath  = [IO.Path]::GetFullPath($SurfaceFile)

    $TempPath = Join-Path $SurfaceDirectory "runtime.surface.tmp"

    $ReplaceBackup = Join-Path $SurfaceDirectory "runtime.surface.replace.bak"

    try {

        # -------------------------------------------------
        # Ensure destination directory
        # -------------------------------------------------

        if (-not (Test-Path -LiteralPath $SurfaceDirectory -PathType Container)) {

            New-Item `
                -ItemType Directory `
                -Path $SurfaceDirectory `
                -Force `
                -ErrorAction Stop |
                Out-Null
        }

        # -------------------------------------------------
        # Serialize
        # -------------------------------------------------

        $Json = $Document | ConvertTo-Json -Depth 20

        if ([string]::IsNullOrWhiteSpace($Json)) {
            throw "SURFACE_SERIALIZATION_EMPTY"
        }

        # -------------------------------------------------
        # Write temporary file
        # -------------------------------------------------

        [IO.File]::WriteAllText(
            $TempPath,
            $Json,
            $Utf8NoBom
        )

        if (-not (Test-Path -LiteralPath $TempPath -PathType Leaf)) {
            throw "SURFACE_TEMP_FILE_NOT_CREATED"
        }

        # -------------------------------------------------
        # Validate temporary document
        # -------------------------------------------------

        $TempDocument = Read-ValidRuntimeSurface -Path $TempPath

        if ($null -eq $TempDocument) {
            throw "SURFACE_TEMP_VALIDATION_FAILED"
        }

        # -------------------------------------------------
        # Install
        # -------------------------------------------------

        if (Test-Path -LiteralPath $DestinationPath -PathType Leaf) {

            [IO.File]::Replace(
                $TempPath,
                $DestinationPath,
                $ReplaceBackup
            )

            if (Test-Path -LiteralPath $ReplaceBackup -PathType Leaf) {
                $InvalidArchive = Join-Path $SurfaceBackupDir "runtime.surface.invalid.bak"

                Move-Item `
                    -LiteralPath $ReplaceBackup `
                    -Destination $InvalidArchive `
                    -Force `
                    -ErrorAction Stop
            }
        }
        else {

            [IO.File]::Move(
                $TempPath,
                $DestinationPath
            )

            Write-Log "INFO" "SURFACE_INITIAL_INSTALL_SUCCESS"
        }

        # -------------------------------------------------
        # Verify installed file
        # -------------------------------------------------

        $Installed = Read-ValidRuntimeSurface -Path $DestinationPath
        if ($null -eq $Installed) {
            throw "SURFACE_POST_WRITE_VALIDATION_FAILED"
        }

        return $true
    }
    catch {

        Write-Log `
            "ERROR" `
            "SURFACE_ATOMIC_WRITE_FAILED Temp=$TempPath Target=$DestinationPath Error=$($_.Exception.Message)"

        throw
    }
    finally {

        foreach ($TemporaryFile in @($TempPath, $ReplaceBackup)) {

            if (Test-Path -LiteralPath $TemporaryFile -PathType Leaf) {

                Remove-Item `
                    -LiteralPath $TemporaryFile `
                    -Force `
                    -ErrorAction SilentlyContinue
            }
        }
    }
}

# =========================================================
# PATH NORMALIZATION
# =========================================================

function Normalize-RelativePath {
    param([Parameter(Mandatory = $true)][string]$Path)

    if ([string]::IsNullOrWhiteSpace($Path)) {
        throw "SURFACE_RELATIVE_PATH_EMPTY"
    }

    $Normalized = $Path.Replace('/', '\')
    # Surface entries must be relative paths. Do not silently convert rooted paths.
    if ([IO.Path]::IsPathRooted($Normalized) -or $Normalized -match '^[A-Za-z]:') {
        throw "SURFACE_PATH_MUST_BE_RELATIVE"
    }

    $Segments = @($Normalized -split '\\')
    if ($Segments -contains '..' -or $Segments -contains '.') {
        throw "SURFACE_PATH_TRAVERSAL"
    }

    if ($Segments -contains '') {
        $Normalized = ($Segments | Where-Object { $_ -ne '' }) -join '\'
    }

    if ([string]::IsNullOrWhiteSpace($Normalized)) {
        throw "SURFACE_RELATIVE_PATH_EMPTY"
    }

    return $Normalized
}

# =========================================================
# SAFE TARGET RESOLUTION
# =========================================================

function Resolve-SafeTarget {
    param(
        [string]$RelativePath
    )

    $RelativePath = Normalize-RelativePath $RelativePath
    $Target = Join-Path $Root $RelativePath
    $FullTarget = [IO.Path]::GetFullPath($Target)
    $FullRoot   = [IO.Path]::GetFullPath($Root)

    if (
        !$FullTarget.StartsWith(
            $FullRoot + [IO.Path]::DirectorySeparatorChar,
            [StringComparison]::OrdinalIgnoreCase
        )
    ) {
        throw "DEPLOYMENT_TARGET_OUTSIDE_RUNTIME"
    }

    return $FullTarget
}

# =========================================================
# BUILD INITIAL RUNTIME SURFACE
# =========================================================

function Get-RuntimeSurfaceSnapshot {
    param([switch]$Quiet)

    if (-not $Quiet) {
        Write-Log "INFO" "SURFACE_SCAN_START Root=$Root"
    }

    $Entries = New-Object 'System.Collections.Generic.List[object]'
    $ExcludedRoots = @(
        [IO.Path]::GetFullPath($Downloads).TrimEnd('\'),
        [IO.Path]::GetFullPath($Cache).TrimEnd('\'),
        [IO.Path]::GetFullPath($LogDir).TrimEnd('\')
    )

    $Pending = New-Object 'System.Collections.Generic.Stack[string]'
    $Pending.Push($Root)
    $ScannedCount = 0
    $SkippedCount = 0

    while ($Pending.Count -gt 0) {
        $CurrentDirectory = $Pending.Pop()
        try {
            $Children = Get-ChildItem -LiteralPath $CurrentDirectory -Force -ErrorAction Stop
        }
        catch {
            $SkippedCount++
            if (-not $Quiet) {
                Write-Log "WARN" "SURFACE_SCAN_DIRECTORY_SKIPPED Path=$CurrentDirectory Error=$($_.Exception.Message)"
            }
            continue
        }

        foreach ($Item in $Children) {
            $FullPath = [IO.Path]::GetFullPath($Item.FullName)
            $Excluded = $false

            foreach ($ExcludedRoot in $ExcludedRoots) {
                if (
                    $FullPath.Equals($ExcludedRoot, [StringComparison]::OrdinalIgnoreCase) -or
                    $FullPath.StartsWith($ExcludedRoot + [IO.Path]::DirectorySeparatorChar, [StringComparison]::OrdinalIgnoreCase)
                ) {
                    $Excluded = $true
                    break
                }
            }
            if ($Excluded) { continue }

            $IsReparsePoint = (($Item.Attributes -band [IO.FileAttributes]::ReparsePoint) -ne 0)
            $Relative = $FullPath.Substring($Root.TrimEnd('\').Length).TrimStart('\', '/')
            $Relative = $Relative.Replace('/', '\')

            if ($Item.PSIsContainer) {
                $Entries.Add([PSCustomObject]@{ relative = $Relative; type = 'directory' })
                if (-not $IsReparsePoint) { $Pending.Push($FullPath) }
            }
            else {
                $Entries.Add([PSCustomObject]@{ relative = $Relative; type = 'file' })
            }
            $ScannedCount++
        }
    }

    $SurfaceRelative = 'NEXUS\SCHEMAS\runtime\runtime.surface.json'
    if (-not (@($Entries | Where-Object { $_.relative -ieq $SurfaceRelative -and $_.type -eq 'file' }).Count)) {
        $Entries.Add([PSCustomObject]@{ relative = $SurfaceRelative; type = 'file' })
    }

    $SortedEntries = @($Entries | Sort-Object @{ Expression = { $_.relative.ToLowerInvariant() } }, type)

    if (-not $Quiet) {
        Write-Log "INFO" "SURFACE_SCAN_COMPLETE Entries=$($SortedEntries.Count) Visited=$ScannedCount SkippedDirectories=$SkippedCount"
    }

    return ,$SortedEntries
}

# =========================================================
# NEW RUNTIME SURFACE
# =========================================================

function New-RuntimeSurface {
    param([switch]$ForceWrite, [switch]$Quiet)

    # Quiet suppresses routine logs only; it must never suppress the actual scan.
    $Files = Get-RuntimeSurfaceSnapshot -Quiet:$Quiet
    $ExistingSurface = $null

    if (Test-Path -LiteralPath $SurfaceFile -PathType Leaf) {
        try {
            $ExistingSurface = Get-Content -LiteralPath $SurfaceFile -Raw -Encoding UTF8 | ConvertFrom-Json -ErrorAction Stop
        }
        catch {
            if (-not $Quiet) {
                Write-Log "WARN" "SURFACE_EXISTING_INVALID Rebuilding Error=$($_.Exception.Message)"
            }
        }
    }

    $Changed = $true
    if ($ExistingSurface -and $ExistingSurface.surface -and $ExistingSurface.surface.entries) {
        $OldCanonical = @($ExistingSurface.surface.entries | ForEach-Object { "$($_.type)|$($_.relative.ToLowerInvariant())" } | Sort-Object)
        $NewCanonical = @($Files | ForEach-Object { "$($_.type)|$($_.relative.ToLowerInvariant())" } | Sort-Object)
        $Changed = (($OldCanonical -join "`n") -cne ($NewCanonical -join "`n"))
    }
    elseif ($ExistingSurface -and $ExistingSurface.surface -and $ExistingSurface.surface.files) {
        $Changed = $true
    }

    if (-not $Changed -and -not $ForceWrite) {
        if (-not $Quiet) { Write-Log "INFO" "SURFACE_SCAN_NO_CHANGES Entries=$($Files.Count)" }
        $script:LastSurfaceScan = Get-Date
        return $ExistingSurface
    }
 
    # Preserve the last valid authoritative Surface before replacement.
    $PreviousSurface = Read-ValidRuntimeSurface -Path $SurfaceFile
    if ($PreviousSurface) {

        try {
            Backup-ValidRuntimeSurface -Document $PreviousSurface |
                Out-Null
        }
        catch {
            throw "SURFACE_BACKUP_BEFORE_UPDATE_FAILED: $($_.Exception.Message)"
        }
    }
    $Created = (Get-Date).ToUniversalTime().ToString('o')
    if ($ExistingSurface -and $ExistingSurface.surface -and $ExistingSurface.surface.created) {
        $Created = [string]$ExistingSurface.surface.created
    }

    $Surface = [PSCustomObject]@{
        surface = [PSCustomObject]@{
            name = 'KAYA NEXUS RUNTIME SURFACE'
            worker      = $script:WorkerName
            version     = $script:ScriptVersion
            generation = [guid]::NewGuid().ToString()
            created = $Created
            updated = (Get-Date).ToUniversalTime().ToString('o')
            root = $Root
            entry_count = $Files.Count
            files = @($Files | Where-Object { $_.type -eq 'file' })
            entries = @($Files)
        }
    }

    Write-RuntimeSurfaceAtomic -Document $Surface |
        Out-Null

    if (-not $Quiet) {
        Write-Log "INFO" "SURFACE_UPDATED Entries=$($Files.Count) Files=$(@($Files | Where-Object { $_.type -eq 'file' }).Count) Generation=$($Surface.surface.generation)"
    }
    $script:LastSurfaceScan = Get-Date
    $script:SurfaceDirty = $false
    return $Surface
}

# =========================================================
# RUNTIME SURFACE VALIDATION
# =========================================================

function Test-RuntimeSurfaceDocument {

    param(
        [object]$Document
    )

    if ($null -eq $Document) {
        return $false
    }

    if ($null -eq $Document.surface) {
        return $false
    }

    $S = $Document.surface

    if ([string]::IsNullOrWhiteSpace([string]$S.root)) {
        return $false
    }

    if (-not $S.generation) {
        return $false
    }

    if ($null -eq $S.entries -and $null -eq $S.files) {
        return $false
    }

    $Entries = @()

    if ($null -ne $S.entries) {
        $Entries = @($S.entries)
    }
    elseif ($null -ne $S.files) {
        $Entries = @($S.files)
    }

    if ($Entries.Count -eq 0) {
        return $false
    }

    foreach ($Entry in $Entries) {

        if (
            [string]::IsNullOrWhiteSpace([string]$Entry.relative) -or
            [string]::IsNullOrWhiteSpace([string]$Entry.type)
        ) {
            return $false
        }

        if ($Entry.type -notin @("file", "directory")) {
            return $false
        }

        try {
            [void](Normalize-RelativePath ([string]$Entry.relative))
        }
        catch {
            return $false
        }
    }

    return $true
}

# =========================================================
# READ AND VALIDATE SURFACE FILE
# =========================================================

function Read-ValidRuntimeSurface {

    param(
        [Parameter(Mandatory = $true)]
        [string]$Path
    )

    if (-not (Test-Path -LiteralPath $Path -PathType Leaf)) {
        return $null
    }

    try {

        $Info = Get-Item -LiteralPath $Path -ErrorAction Stop

        if ($Info.Length -le 0) {
            return $null
        }

        $Raw = [System.IO.File]::ReadAllText($Path)

        if ([string]::IsNullOrWhiteSpace($Raw)) {
            return $null
        }

        $Document = $Raw | ConvertFrom-Json -ErrorAction Stop

        if (-not (Test-RuntimeSurfaceDocument $Document)) {
            return $null
        }

        $DocumentRoot = [IO.Path]::GetFullPath(
            [string]$Document.surface.root
        ).TrimEnd('\')

        $ExpectedRoot = [IO.Path]::GetFullPath(
            $Root
        ).TrimEnd('\')

        if (-not $DocumentRoot.Equals(
            $ExpectedRoot,
            [StringComparison]::OrdinalIgnoreCase
        )) {
            return $null
        }

        return $Document
    }
    catch {
        return $null
    }
}

# =========================================================
# BACKUP LAST VALID SURFACE
# =========================================================

function Backup-ValidRuntimeSurface {

    param(
        [object]$Document
    )

    if (-not (Test-RuntimeSurfaceDocument $Document)) {
        throw "SURFACE_BACKUP_SOURCE_INVALID"
    }

    $BackupName = "runtime.surface.json"
    $BackupPath = Join-Path $SurfaceBackupDir $BackupName
    $Json = $Document | ConvertTo-Json -Depth 20

    [System.IO.File]::WriteAllText(
        $BackupPath, $Json, $Utf8NoBom
    )

    $Verified = Read-ValidRuntimeSurface -Path $BackupPath
    if (-not $Verified) {

        Remove-Item `
            -LiteralPath $BackupPath `
            -Force `
            -ErrorAction SilentlyContinue

        throw "SURFACE_BACKUP_VERIFICATION_FAILED"
    }

    return $BackupPath
}

# =========================================================
# FIND LATEST VALID SURFACE BACKUP
# =========================================================

function Get-LatestValidSurfaceBackup {

    if (-not (Test-Path -LiteralPath $SurfaceBackupDir -PathType Container)) {
        return $null
    }

    $Candidates = @(
        Get-ChildItem `
            -LiteralPath $SurfaceBackupDir `
            -Filter "runtime.surface.*.json" `
            -File `
            -ErrorAction SilentlyContinue |
        Sort-Object LastWriteTimeUtc -Descending
    )

    foreach ($Candidate in $Candidates) {

        $Document = Read-ValidRuntimeSurface -Path $Candidate.FullName

        if ($Document) {

            Write-Log "INFO" "SURFACE_VALID_BACKUP_FOUND Path=$($Candidate.FullName)"

            return [PSCustomObject]@{
                Path     = $Candidate.FullName
                Document = $Document
            }
        }

        Write-Log "WARN" "SURFACE_BACKUP_INVALID Path=$($Candidate.FullName)"
    }

    return $null
}

# =========================================================
# LOAD / SELF-RECOVER RUNTIME SURFACE
# =========================================================

function Load-RuntimeSurface {

    Write-Log "INFO" "SURFACE_LOAD_START"

    # -----------------------------------------------------
    # 1. Try current authoritative Surface
    # -----------------------------------------------------

    $Current = Read-ValidRuntimeSurface -Path $SurfaceFile

    if ($Current) {
        return $Current
    }

    Write-Log "WARN" "SURFACE_INVALID_OR_MISSING Recovery=STARTED"

    # -----------------------------------------------------
    # 2. Try restoring the latest valid backup
    # -----------------------------------------------------

    $Backup = Get-LatestValidSurfaceBackup

    if ($Backup) {

        try {

            Write-Log "WARN" "SURFACE_RECOVERY_SOURCE=BACKUP Path=$($Backup.Path)"

            Write-RuntimeSurfaceAtomic -Document $Backup.Document |
                Out-Null

            $Restored = Read-ValidRuntimeSurface -Path $SurfaceFile

            if (-not $Restored) {
                throw "SURFACE_BACKUP_RESTORE_VERIFICATION_FAILED"
            }

            Write-Log "INFO" "SURFACE_BACKUP_RESTORED Generation=$($Restored.surface.generation)"

            # Surface is restored and usable.
            # Continue with an immediate reconciliation scan.
            try {

                Write-Log "INFO" "SURFACE_RECOVERY_RESCAN_START"

                $Fresh = New-RuntimeSurface -ForceWrite

                if (Test-RuntimeSurfaceDocument $Fresh) {

                    Write-Log "INFO" "SURFACE_RECOVERY_RESCAN_SUCCESS Generation=$($Fresh.surface.generation)"

                    return $Fresh
                }

                throw "SURFACE_RECOVERY_RESCAN_INVALID"
            }
            catch {

                Write-Log "WARN" "SURFACE_RESCAN_FAILED_RETAINING_BACKUP Error=$($_.Exception.Message)"

                # A valid restored backup remains authoritative.
                return $Restored
            }
        }
        catch {

            Write-Log "ERROR" "SURFACE_BACKUP_RECOVERY_FAILED Error=$($_.Exception.Message)"
        }
    }

    # -----------------------------------------------------
    # 3. No usable backup: rebuild from filesystem
    # -----------------------------------------------------

    Write-Log "WARN" "SURFACE_RECOVERY_SOURCE=FILESYSTEM_SCAN"

    try {

        $Rebuilt = New-RuntimeSurface -ForceWrite

        if (-not (Test-RuntimeSurfaceDocument $Rebuilt)) {
            throw "SURFACE_REBUILD_VALIDATION_FAILED"
        }

        Write-Log "INFO" "SURFACE_REBUILD_SUCCESS Generation=$($Rebuilt.surface.generation)"

        return $Rebuilt
    }
    catch {

        Write-Log "ERROR" "SURFACE_REBUILD_FAILED Error=$($_.Exception.Message)"

        # Do not silently claim that Surface is healthy.
        # Keep the engine alive so its reconciliation loop can retry.
        $script:SurfaceDirty = $true

        return $null
    }
}

# =========================================================
# RESOLVE DEPLOYMENT TARGET FROM SURFACE
#
# NO EXTENSION RULES.
#
# Surface decides where the artifact belongs.
# =========================================================

function Resolve-DeploymentTarget {
    param(
        [object]$Surface,
        [string]$ArtifactName
    )

    if (!$Surface) {
        throw "RUNTIME_SURFACE_NOT_LOADED"
    }

    $Matches = @()

    foreach ($Entry in $Surface.surface.files) {

        if ($Entry.type -and $Entry.type -ne 'file') {
            continue
        }

        if ([string]::IsNullOrWhiteSpace($Entry.relative)) {
            continue
        }

        $Relative = Normalize-RelativePath $Entry.relative

        $Leaf = Split-Path `
            -Path $Relative `
            -Leaf

        if (
            $Leaf.Equals(
                $ArtifactName,
                [StringComparison]::OrdinalIgnoreCase
            )
        ) {
            $Matches += $Relative
        }
    }

    if ($Matches.Count -eq 0) {
        throw "ARTIFACT_NOT_IN_RUNTIME_SURFACE"
    }

    if ($Matches.Count -gt 1) {
        throw "AMBIGUOUS_SURFACE_TARGET"
    }

    return Resolve-SafeTarget $Matches[0]
}

# =========================================================
# SELF UPDATE PROTECTION
# =========================================================

function Test-SelfUpdate {
    param(
        [string]$Target
    )

    $TargetFull = [IO.Path]::GetFullPath($Target)

    if (
        $TargetFull.Equals(
            $CurrentScript,
            [StringComparison]::OrdinalIgnoreCase
        )
    ) {
        throw "UPDATE_ENGINE_SELF_UPDATE_BLOCKED"
    }
}

# =========================================================
# ARTIFACT VALIDATION
# =========================================================

function Test-Artifact {
    param(
        [string]$Path
    )

    if (!(Test-Path -LiteralPath $Path -PathType Leaf)) {
        throw "ARTIFACT_NOT_FOUND"
    }

    $Item = Get-Item -LiteralPath $Path

    if ($Item.Length -le 0) {
        throw "ARTIFACT_EMPTY"
    }

    $Extension = $Item.Extension.ToLower()

    # PowerShell syntax validation
    if ($Extension -eq ".ps1") {

        $Tokens = $null
        $Errors = $null

        [void][System.Management.Automation.Language.Parser]::ParseFile(
            $Path,
            [ref]$Tokens,
            [ref]$Errors
        )

        if ($Errors -and $Errors.Count -gt 0) {
            $Details = ($Errors | ForEach-Object { "line=$($_.Extent.StartLineNumber) column=$($_.Extent.StartColumnNumber) message=$($_.Message)" }) -join '; '
            throw "POWERSHELL_SYNTAX_INVALID: $Details"
        }
    }

    # JSON validation
    if (
        $Extension -eq ".json" -or
        $Path.ToLower().EndsWith(".contract.json")
    ) {

        try {
            Get-Content `
                -LiteralPath $Path `
                -Raw `
                -Encoding UTF8 |
                ConvertFrom-Json |
                Out-Null
        }
        catch {
            throw "JSON_INVALID"
        }
    }

    return $true
}

# =========================================================
# HASH COMPARISON
# =========================================================

function Test-ArtifactMatch {
    param(
        [string]$Source,
        [string]$Target
    )

    if (!(Test-Path -LiteralPath $Source -PathType Leaf)) {
        throw "SOURCE_ARTIFACT_NOT_FOUND"
    }

    if (!(Test-Path -LiteralPath $Target -PathType Leaf)) {
        return $false
    }

    $Sha256 = [System.Security.Cryptography.SHA256]::Create()

    try {
        $SourceStream = [System.IO.File]::OpenRead($Source)

        try {
            $SourceBytes = $Sha256.ComputeHash($SourceStream)
        }
        finally {
            $SourceStream.Dispose()
        }

        $TargetStream = [System.IO.File]::OpenRead($Target)

        try {
            $TargetBytes = $Sha256.ComputeHash($TargetStream)
        }
        finally {
            $TargetStream.Dispose()
        }

        $SourceHash = [System.BitConverter]::ToString($SourceBytes).Replace("-", "")
        $TargetHash = [System.BitConverter]::ToString($TargetBytes).Replace("-", "")

        return $SourceHash.Equals(
            $TargetHash,
            [System.StringComparison]::OrdinalIgnoreCase
        )
    }
    finally {
        $Sha256.Dispose()
    }
}

# =========================================================
# BACKUP
# =========================================================

function Backup-Target {
    param(
        [string]$Target
    )

    if (!(Test-Path -LiteralPath $Target -PathType Leaf)) {
        return $null
    }

    $BackupName = (
        [IO.Path]::GetFileName($Target) +
        "." +
        (Get-Date -Format "yyyyMMddHHmmssfff") +
        ".bak"
    )

    $BackupPath = Join-Path $Backups $BackupName

    Copy-Item `
        -LiteralPath $Target `
        -Destination $BackupPath `
        -Force

    return $BackupPath
}

# =========================================================
# ROLLBACK
# =========================================================

function Restore-Backup {
    param(
        [string]$Backup,
        [string]$Target
    )

    if (
        [string]::IsNullOrWhiteSpace($Backup) -or
        !(Test-Path -LiteralPath $Backup -PathType Leaf)
    ) {
        Write-Log "WARN" "ROLLBACK_SKIPPED No backup available"
        return
    }

    Copy-Item `
        -LiteralPath $Backup `
        -Destination $Target `
        -Force

    Write-Log `
        "WARN" `
        "ROLLBACK_COMPLETE Target=$Target"
}

# =========================================================
# DEPLOY ONE ARTIFACT
# =========================================================

function Deploy-Artifact {
    param(
        [string]$ArtifactPath,
        [object]$Surface
    )

    $ArtifactName = Split-Path `
        -Path $ArtifactPath `
        -Leaf

    Write-Log `
        "INFO" `
        "ARTIFACT_DETECTED Name=$ArtifactName"

    # Resolve through Surface only.
    try {
        $Target = Resolve-DeploymentTarget `
            -Surface $Surface `
            -ArtifactName $ArtifactName
    }
    catch {
        Write-Log `
            "WARN" `
            "WAITING_FOR_SURFACE Name=$ArtifactName"

        return $false
    }

    Write-Log `
        "INFO" `
        "DEPLOYMENT_TARGET Name=$ArtifactName Target=$Target"

    Test-SelfUpdate $Target

    Test-Artifact $ArtifactPath

    # Already identical
    if (Test-ArtifactMatch $ArtifactPath $Target) {

        Write-Log `
            "INFO" `
            "ARTIFACT_ALREADY_CURRENT Name=$ArtifactName"

        Remove-Item `
            -LiteralPath $ArtifactPath `
            -Force

        return $true
    }

    # Ensure target directory exists.
    $TargetDirectory = Split-Path `
        -Path $Target `
        -Parent

    if (!(Test-Path -LiteralPath $TargetDirectory)) {

        New-Item `
            -ItemType Directory `
            -Path $TargetDirectory `
            -Force |
            Out-Null
    }

    # Stage
    $StagePath = Join-Path `
        $Staging `
        $ArtifactName

    if (Test-Path -LiteralPath $StagePath) {
        Remove-Item `
            -LiteralPath $StagePath `
            -Force
    }

    Copy-Item `
        -LiteralPath $ArtifactPath `
        -Destination $StagePath `
        -Force

    Test-Artifact $StagePath

    # Backup
    $Backup = Backup-Target $Target

    try {

        Copy-Item `
            -LiteralPath $StagePath `
            -Destination $Target `
            -Force

        # Verify target
        Test-Artifact $Target

        if (!(Test-ArtifactMatch $StagePath $Target)) {
            throw "DEPLOYMENT_VERIFICATION_FAILED"
        }

        Write-Log `
            "INFO" `
            "DEPLOY_SUCCESS Name=$ArtifactName Target=$Target"

        # Remove successfully processed download.
        Remove-Item `
            -LiteralPath $ArtifactPath `
            -Force

        if (Test-Path -LiteralPath $StagePath) {
            Remove-Item `
                -LiteralPath $StagePath `
                -Force
        }

        return $true
    }
    catch {

        Write-Log `
            "ERROR" `
            "DEPLOY_FAILED Name=$ArtifactName Error=$($_.Exception.Message)"

        try {
            Restore-Backup `
                -Backup $Backup `
                -Target $Target
        }
        catch {
            Write-Log `
                "ERROR" `
                "ROLLBACK_FAILED Name=$ArtifactName Error=$($_.Exception.Message)"
        }

        if (Test-Path -LiteralPath $StagePath) {
            Remove-Item `
                -LiteralPath $StagePath `
                -Force
        }

        # IMPORTANT:
        # Download remains in downloads for retry.
        return $false
    }
}

# =========================================================
# INITIAL SURFACE
# =========================================================

try {

    $RuntimeSurface = Load-RuntimeSurface

    if ($null -eq $RuntimeSurface) {

        $script:SurfaceDirty = $true

        Write-Log "ERROR" "UPDATE_ENGINE_DEGRADED Surface=UNAVAILABLE Deployment=BLOCKED"
    }
    else {

    }

}
catch {

    Write-Log `
        "ERROR" `
        "SURFACE_LOAD_FAILED Error=$($_.Exception.Message)"

    throw
}

# =========================================================
# FILESYSTEM CHANGE WATCHER + PERIODIC RECONCILIATION
# =========================================================

$Watcher = $null
$WatcherEvents = @()
$global:NexusSurfaceDirty = $false
$global:NexusSurfaceLastEventUtc = [datetime]::MinValue
$global:NexusSurfaceIgnoreRoots = @($Downloads, $Cache, $LogDir)
$global:NexusSurfaceFile = [IO.Path]::GetFullPath($SurfaceFile)

try {
    $Watcher = New-Object System.IO.FileSystemWatcher
    $Watcher.Path = $Root
    $Watcher.IncludeSubdirectories = $true
    $Watcher.NotifyFilter = [IO.NotifyFilters]'FileName, DirectoryName, LastWrite, Size, CreationTime'
    $Watcher.InternalBufferSize = 32768
    $Watcher.EnableRaisingEvents = $false

    foreach ($EventName in @('Created', 'Changed', 'Deleted', 'Renamed')) {
        $WatcherEvents += Register-ObjectEvent -InputObject $Watcher -EventName $EventName -SourceIdentifier "NEXUS_SURFACE_$EventName" -Action {
            try {
                $ChangedPath = [IO.Path]::GetFullPath([string]$Event.SourceEventArgs.FullPath)
                $Ignore = $false

                foreach ($IgnoreRoot in @($global:NexusSurfaceIgnoreRoots)) {
                    $IgnoreFull = [IO.Path]::GetFullPath([string]$IgnoreRoot).TrimEnd('\')
                    if ($ChangedPath.Equals($IgnoreFull, [StringComparison]::OrdinalIgnoreCase) -or
                        $ChangedPath.StartsWith($IgnoreFull + [IO.Path]::DirectorySeparatorChar, [StringComparison]::OrdinalIgnoreCase)) {
                        $Ignore = $true
                        break
                    }
                }

                # The Surface file is output from this engine, not an input trigger.
                if ($ChangedPath.Equals($global:NexusSurfaceFile, [StringComparison]::OrdinalIgnoreCase) -or
                    $ChangedPath.Equals(($global:NexusSurfaceFile + '.tmp'), [StringComparison]::OrdinalIgnoreCase)) {
                    $Ignore = $true
                }

                # Ignore transient/editor artifacts that do not represent runtime entries.
                $Leaf = [IO.Path]::GetFileName($ChangedPath)
                if ($Leaf -match '(?i)(\.tmp|\.bak|~)$') { $Ignore = $true }

                if (-not $Ignore) {
                    $global:NexusSurfaceLastEventUtc = [datetime]::UtcNow
                    $global:NexusSurfaceDirty = $true
                }
            }
            catch {
                # A malformed watcher notification must not terminate the engine.
            }
        }
    }

    $Watcher.EnableRaisingEvents = $true
    Write-Log "INFO" "SURFACE_WATCHER_READY Root=$Root DebounceSeconds=$SurfaceDebounceSeconds MinScanIntervalSeconds=$SurfaceMinimumScanIntervalSeconds PeriodicSeconds=$SurfaceRescanSeconds"
}
catch {
    Write-Log "WARN" "SURFACE_WATCHER_UNAVAILABLE PeriodicRescanRemainsEnabled Error=$($_.Exception.Message)"
}

# A scan at startup establishes a known baseline and initializes the safety timer.
$script:LastSurfaceScan = Get-Date
$global:NexusSurfaceDirty = $false
$global:NexusSurfaceLastEventUtc = [datetime]::MinValue

# =========================================================
# PERSISTENT WATCH LOOP
# =========================================================

while ($true) {
    try {
        $Now = Get-Date
        $NowUtc = [datetime]::UtcNow
        $WatcherDirty = [bool]$global:NexusSurfaceDirty
        $SecondsSinceLastScan = ($Now - $script:LastSurfaceScan).TotalSeconds
        $SecondsSinceLastEvent = [double]::MaxValue

        if ($global:NexusSurfaceLastEventUtc -ne [datetime]::MinValue) {
            $SecondsSinceLastEvent = ($NowUtc - $global:NexusSurfaceLastEventUtc).TotalSeconds
        }

        $DebounceSatisfied = ($WatcherDirty -and $SecondsSinceLastEvent -ge $SurfaceDebounceSeconds)
        $MinimumIntervalSatisfied = ($SecondsSinceLastScan -ge $SurfaceMinimumScanIntervalSeconds)
        $PeriodicRescanDue = ($SecondsSinceLastScan -ge $SurfaceRescanSeconds)
        $ShouldScan = (($DebounceSatisfied -and $MinimumIntervalSatisfied) -or $PeriodicRescanDue)

        if ($ShouldScan) {
            if ($PeriodicRescanDue -and -not $DebounceSatisfied) {
                $ScanReason = 'PERIODIC'
            }
            elseif ($DebounceSatisfied) {
                $ScanReason = 'FILESYSTEM_CHANGE'
            }
            else {
                $ScanReason = 'RECONCILIATION'
            }

            # Clear before scanning. A new event during the scan sets it back to true.
            $global:NexusSurfaceDirty = $false
            $script:LastSurfaceScanReason = $ScanReason
            try {
                $RuntimeSurface = New-RuntimeSurface -Quiet
                $script:LastSurfaceScan = Get-Date
            }
            catch {
                $global:NexusSurfaceDirty = $true
                Write-Log "ERROR" "SURFACE_RESCAN_FAILED Reason=$ScanReason Error=$($_.Exception.Message)"
            }
        }

        # -------------------------------------------------
        # Check download queue every cycle, independent of Surface scans.
        # -------------------------------------------------
        $Artifacts = @(Get-ChildItem -LiteralPath $Downloads -File -Force -ErrorAction Stop)
        if ($Artifacts.Count -gt 0) {
            foreach ($Artifact in $Artifacts) {
                try {
                    $Success = Deploy-Artifact -ArtifactPath $Artifact.FullName -Surface $RuntimeSurface

                    if ($Success -and $Artifact.Name.Equals('runtime.surface.json', [StringComparison]::OrdinalIgnoreCase)) {
                        try {
                            $RuntimeSurface = Load-RuntimeSurface
                            Write-Log "INFO" "RUNTIME_SURFACE_RELOADED"
                        }
                        catch {
                            Write-Log "ERROR" "NEW_SURFACE_LOAD_FAILED Error=$($_.Exception.Message)"
                        }
                    }
                }
                catch {
                    Write-Log "ERROR" "ARTIFACT_PROCESSING_FAILED Name=$($Artifact.Name) Error=$($_.Exception.Message)"
                }
            }
        }
    }
    catch {
        Write-Log "ERROR" "UPDATE_CYCLE_FAILED Error=$($_.Exception.Message)"
    }

    Start-Sleep -Seconds $PollSeconds
}
