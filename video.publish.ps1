
# =========================================================
# ELMIDOR NEXUS â€” VIDEO PUBLISH
# DISTRIBUTED RUNTIME WORKER
# STABLE / SAFE / NORMALIZED DRIVEN
# =========================================================

param(
    [string]$CommandFile,
    [string]$ExecutionId
)

$ErrorActionPreference = 'Stop'
$Utf8NoBom = New-Object System.Text.UTF8Encoding($false)
$ScriptVersion = '1.0.0'
$WorkerName    = 'video.publish'

# =========================================================
# 1. CONTEXT
# =========================================================

$ContextPath = $env:NEXUS_CONTEXT_PATH

if ([string]::IsNullOrWhiteSpace($ContextPath)) {
    throw "MISSING_NEXUS_CONTEXT_PATH"
}

if (!(Test-Path -LiteralPath $ContextPath -PathType Leaf)) {
    throw "CONTEXT_NOT_FOUND: $ContextPath"
}

$Context = Get-Content `
    -LiteralPath $ContextPath `
    -Raw |
    ConvertFrom-Json

$Root = [string]$Context.PATHS.ROOT

if ([string]::IsNullOrWhiteSpace($Root)) {
    throw "NEXUS_ROOT_NOT_DEFINED"
}

$Root = [System.IO.Path]::GetFullPath($Root)

# Sèl rasin Personal OS worker sa a bezwen.
$PersonalOSRoot = Join-Path `
    $Root `
    "ENTITY\PROFILE\PERSONAL-OS"

$script:PersonalOSRoot = $PersonalOSRoot

if (!(Test-Path -LiteralPath $PersonalOSRoot -PathType Container)) {
    throw "PERSONAL_OS_ROOT_NOT_FOUND: $PersonalOSRoot"
}

# =========================================================
# 2. COMMAND
# =========================================================

if ([string]::IsNullOrWhiteSpace($CommandFile)) {
    throw "MISSING_COMMAND_FILE"
}

if (!(Test-Path -LiteralPath $CommandFile -PathType Leaf)) {
    throw "COMMAND_FILE_NOT_FOUND: $CommandFile"
}

if ([string]::IsNullOrWhiteSpace($ExecutionId)) {
    throw "MISSING_EXECUTION_ID"
}

$Command = Get-Content `
    -LiteralPath $CommandFile `
    -Raw |
    ConvertFrom-Json

$CommandId = [string]$Command.command_id

if ([string]::IsNullOrWhiteSpace($CommandId)) {
    throw "MISSING_COMMAND_ID"
}

# =========================================================
# 3. PATHS
# =========================================================

# KAYA / NEXUS paths
$BusSignalsPath = Join-Path $Root "RUNTIME\BUS\signals"
$StatePath = Join-Path $Root "RUNTIME\ARTIFACTS\results"

$LogValue = Join-Path $Root "RUNTIME\LOGS"
$LogPath = Join-Path $LogValue "videop.publish.log"

$SignalPath = Join-Path $BusSignalsPath "$ExecutionId.worker.json"
$ResultPath = Join-Path $StatePath "$ExecutionId.result.json"

# Personal OS resources
$ConfigPath = Join-Path $PersonalOSRoot "SYSTEM\configuration\publish.config.json"

$MetadataGeneratorPath = Join-Path $PersonalOSRoot "TOOLS\media\publisher\metadata\metadata_generator.ps1"

$UploadAdapterPath = Join-Path $PersonalOSRoot "TOOLS\media\publisher\video.upload.adapters.ps1"

$MetadataRoot = $null
$ReadyPath = $null
$PublishedPath = $null
$FailedPath = $null

# =========================================================
# 4. INIT
# =========================================================

@(
    $BusSignalsPath,
    $StatePath,
    (Split-Path -Parent $LogPath)
) | ForEach-Object {
    if (!(Test-Path -LiteralPath $_)) {
        New-Item `
            -ItemType Directory `
            -Path $_ `
            -Force | Out-Null
    }
}

$VideoResults = @()
$FinalResult = $null
$FinalStatus = "failed"
$FinalMessage = "Worker did not complete."
$StartedAt = (Get-Date).ToUniversalTime().ToString("o")

# =========================================================
# 5. LOGGING
# =========================================================

function Write-Log {
    param(
        [string]$Level,
        [string]$Operation,
        [string]$Message
    )

    $line = "[{0}][{1}][VIDEO.PUBLISH][{2}] {3}" -f `
        (Get-Date -Format o),
        $Level,
        $Operation,
        $Message

    Write-Host $line

    try {
        # Limite log la grandi san limit.
        # Kenbe yon sèl fichye backup.
        if (Test-Path -LiteralPath $script:LogPath) {
            $logFile = Get-Item -LiteralPath $script:LogPath

            if ($logFile.Length -ge 5MB) {
                $backupPath = "$($script:LogPath).1"

                if (Test-Path -LiteralPath $backupPath) {
                    Remove-Item `
                        -LiteralPath $backupPath `
                        -Force
                }

                Move-Item `
                    -LiteralPath $script:LogPath `
                    -Destination $backupPath `
                    -Force
            }
        }

        Add-Content `
            -LiteralPath $script:LogPath `
            -Value $line `
            -Encoding UTF8
    }
    catch {
        Write-Host (
            "[LOG_WRITE_FAILED] " +
            $_.Exception.Message
        )
    }
}

# =========================================================
# 6. JSON HELPERS
# =========================================================

function Read-JsonFile {
    param([string]$Path)

    if (!(Test-Path -LiteralPath $Path -PathType Leaf)) {
        throw "JSON_FILE_NOT_FOUND: $Path"
    }

    $raw = Get-Content -LiteralPath $Path -Raw

    if ([string]::IsNullOrWhiteSpace($raw)) {
        throw "JSON_FILE_EMPTY: $Path"
    }

    return ($raw | ConvertFrom-Json)
}

function Write-JsonFile {
    param(
        [string]$Path,
        [object]$Data
    )

    $directory = Split-Path -Parent $Path

    if (!(Test-Path -LiteralPath $directory)) {
        New-Item `
            -ItemType Directory `
            -Path $directory `
            -Force | Out-Null
    }

    $tempPath = "$Path.tmp"

    $json = ConvertTo-Json `
        -InputObject $Data `
        -Depth 50

    Set-Content `
        -LiteralPath $tempPath `
        -Value $json `
        -Encoding UTF8

    Move-Item `
        -LiteralPath $tempPath `
        -Destination $Path `
        -Force
}

# =========================================================
# 7. WORKER SIGNAL
# =========================================================

function Write-Signal {
    param(
        [string]$Status,
        [int]$Progress = 0,
        [object]$Result = $null,
        [object]$Note = $null
    )

    try {
        $payload = [ordered]@{
            command_id  = $script:CommandId
            execution_id = $script:ExecutionId

            phase       = "worker"
            worker      = $script:WorkerName
            version     = $script:ScriptVersion
            status      = $Status
            progress    = $Progress

            note        = $Note
            result      = $Result
            timestamp   = (Get-Date).ToUniversalTime().ToString("o")
        }

        Write-JsonFile `
            -Path $script:SignalPath `
            -Data $payload
    }
    catch {
        Write-Log `
            -Level "ERROR" `
            -Operation "SIGNAL_WRITE_FAILED" `
            -Message $_.Exception.Message
    }
}

# =========================================================
# 8. PROGRESS
# =========================================================

function Set-Progress {
    param(
        [int]$Progress,
        [string]$Message
    )

    Write-Log `
        -Level "INFO" `
        -Operation "PROGRESS" `
        -Message "$Progress% - $Message"

    Write-Signal `
        -Status "running" `
        -Progress $Progress `
        -Note @{
            message = $Message
        }
}

# =========================================================
# 9. PATH RESOLUTION
# =========================================================

function Resolve-ConfiguredPath {
    param(
        [string]$Value,
        [string]$BasePath
    )

    if ([string]::IsNullOrWhiteSpace($Value)) {
        throw "EMPTY_CONFIGURED_PATH"
    }

    $expanded = [Environment]::ExpandEnvironmentVariables(
        $Value
    )

    if ([System.IO.Path]::IsPathRooted($expanded)) {
        return [System.IO.Path]::GetFullPath($expanded)
    }

    return [System.IO.Path]::GetFullPath(
        (Join-Path $BasePath $expanded)
    )
}

function Move-VideoToOutcome {
    param(
        [Parameter(Mandatory=$true)][string]$VideoPath,
        [Parameter(Mandatory=$true)][string]$DestinationDirectory
    )

    if (!(Test-Path -LiteralPath $VideoPath -PathType Leaf)) {
        throw "VIDEO_FILE_NOT_FOUND_FOR_FINALIZATION: $VideoPath"
    }
    if (!(Test-Path -LiteralPath $DestinationDirectory -PathType Container)) {
        New-Item -ItemType Directory -Path $DestinationDirectory -Force | Out-Null
    }

    $name = [System.IO.Path]::GetFileName($VideoPath)
    $destination = Join-Path $DestinationDirectory $name
    if (Test-Path -LiteralPath $destination) {
        $base = [System.IO.Path]::GetFileNameWithoutExtension($name)
        $ext = [System.IO.Path]::GetExtension($name)
        $destination = Join-Path $DestinationDirectory (
            "{0}_{1}{2}" -f $base, (Get-Date -Format 'yyyyMMdd_HHmmss_fff'), $ext
        )
    }

    Move-Item -LiteralPath $VideoPath -Destination $destination -ErrorAction Stop
    Write-Log -Level 'INFO' -Operation 'VIDEO_FINALIZED' -Message "Moved => '$destination'"
    return $destination
}

# =========================================================
# 10. VIDEO DISCOVERY HELPERS
# =========================================================

function Get-VideoHash {
    param([string]$VideoPath)

    return (
        Get-FileHash `
            -LiteralPath $VideoPath `
            -Algorithm SHA256
    ).Hash.ToLowerInvariant()
}

function Get-ContentSource {
    param(
        [string]$VideoPath,
        [string]$RecordId
    )

    $baseName = [System.IO.Path]::GetFileNameWithoutExtension(
        $VideoPath
    )

    $possibleFiles = @(
        "$VideoPath.content.json"
        (Join-Path $script:MetadataRoot "$baseName.content.json")
    )

    if (![string]::IsNullOrWhiteSpace($RecordId)) {
        $possibleFiles += Join-Path `
            (Join-Path $script:MetadataRoot $RecordId) `
            "content.json"
    }

    foreach ($path in $possibleFiles) {
        if (!(Test-Path -LiteralPath $path -PathType Leaf)) {
            continue
        }

        try {
            $content = Read-JsonFile -Path $path

            $subject = ""
            $summary = ""
            $contentRecordId = ""
            $contentLanguage = ""

            if ($null -ne $content.PSObject.Properties["subject"]) {
                $subject = [string]$content.subject
            }
            if ($null -ne $content.PSObject.Properties["summary"]) {
                $summary = [string]$content.summary
            }
            if ($null -ne $content.PSObject.Properties["recordId"]) {
                $contentRecordId = [string]$content.recordId
            }
            if ($null -ne $content.PSObject.Properties["record_id"] -and
                [string]::IsNullOrWhiteSpace($contentRecordId)) {
                $contentRecordId = [string]$content.record_id
            }
            if ($null -ne $content.PSObject.Properties["language"]) {
                $contentLanguage = [string]$content.language
            }

            if (
                ![string]::IsNullOrWhiteSpace($subject) -or
                ![string]::IsNullOrWhiteSpace($summary)
            ) {
                return [PSCustomObject]@{
                    subject = $subject
                    summary = $summary
                    record_id = $contentRecordId
                    language = $contentLanguage
                    source = $path
                }
            }
        }
        catch {
            Write-Log `
                -Level "ERROR" `
                -Operation "CONTENT_SOURCE_INVALID" `
                -Message "$path : $($_.Exception.Message)"
        }
    }

    return $null
}

# =========================================================
# 11. METADATA DISCOVERY
# =========================================================

function Find-VideoMetadata {
    param(
        [string]$VideoPath,
        [string]$VideoHash,
        [string]$Platform
    )

    if (!(Test-Path -LiteralPath $script:MetadataRoot)) {
        return $null
    }

    $metadataFileName = "$Platform.json"

    $files = Get-ChildItem `
        -LiteralPath $script:MetadataRoot `
        -Filter $metadataFileName `
        -File `
        -Recurse `
        -ErrorAction SilentlyContinue

    foreach ($file in $files) {
        try {
            $metadata = Read-JsonFile -Path $file.FullName

            # SHA256 se idantite prensipal videyo a.
            $storedHash = ([string]$metadata.sha256).Trim().ToLowerInvariant()
            if ($storedHash -ne $VideoHash.Trim().ToLowerInvariant()) {
                continue
            }

            # Platfòm nan dwe koresponn tou.
            if (
                [string]$metadata.platform -ine $Platform
            ) {
                continue
            }

            return [PSCustomObject]@{
                path = $file.FullName
                data = $metadata
            }
        }
        catch {
            Write-Log `
                -Level "ERROR" `
                -Operation "METADATA_READ_FAILED" `
                -Message "$($file.FullName) : $($_.Exception.Message)"
        }
    }

    return $null
}

# =========================================================
# 12. METADATA VALIDATION
# =========================================================

function Test-VideoMetadata {
    param(
        [object]$Metadata,
        [string]$Platform
    )

    if ($null -eq $Metadata) {
        return [PSCustomObject]@{
            valid = $false
            reason = "METADATA_NOT_FOUND"
        }
    }

    if ([string]::IsNullOrWhiteSpace(
        [string]$Metadata.recordId
    )) {
        return [PSCustomObject]@{
            valid = $false
            reason = "RECORD_ID_MISSING"
        }
    }

    if (
        $Platform -eq "youtube" -and
        [string]::IsNullOrWhiteSpace([string]$Metadata.title)
    ) {
        return [PSCustomObject]@{
            valid = $false
            reason = "TITLE_MISSING"
        }
    }

    if ([string]::IsNullOrWhiteSpace(
        [string]$Metadata.description
    )) {
        return [PSCustomObject]@{
            valid = $false
            reason = "DESCRIPTION_MISSING"
        }
    }

    if (
        $Platform -eq "youtube" -and
        ([string]$Metadata.title).Length -gt 100
    ) {
        return [PSCustomObject]@{
            valid = $false
            reason = "TITLE_TOO_LONG"
        }
    }

    return [PSCustomObject]@{
        valid = $true
        reason = "VALID"
    }
}

# =========================================================
# 13. METADATA GENERATION
# =========================================================

function Invoke-MetadataGeneration {
    param(
        [string]$VideoPath,
        [string]$Subject,
        [string]$Summary,
        [string]$RecordId,
        [string]$Language
    )

    if (!(Test-Path -LiteralPath $script:MetadataGeneratorPath)) {
        throw "METADATA_GENERATOR_NOT_FOUND"
    }

    Write-Log `
        -Level "INFO" `
        -Operation "METADATA_GENERATION" `
        -Message "Calling metadata_generator.ps1"

    & $script:MetadataGeneratorPath `
        -VideoPath $VideoPath `
        -Subject $Subject `
        -Summary $Summary `
        -RecordID $RecordId `
        -Language $Language |
        Out-Null

    if (!$?) {
        throw "METADATA_GENERATOR_FAILED"
    }
}

# =========================================================
# 14. PROCESS ONE VIDEO
# =========================================================

function Invoke-VideoPreflight {
    param(
        [System.IO.FileInfo]$Video,
        [string]$Platform,
        [string]$RequestedRecordId,
        [string]$Language
    )

    $hash = Get-VideoHash -VideoPath $Video.FullName
    Write-Log `
        -Level "INFO" `
        -Operation "VIDEO_DISCOVERED" `
        -Message "$($Video.Name) SHA256=$hash"

    # Premye chwa: metadata ki deja egziste.
    $metadataMatch = Find-VideoMetadata `
        -VideoPath $Video.FullName `
        -VideoHash $hash `
        -Platform $Platform

    if ($null -ne $metadataMatch) {
        $validation = Test-VideoMetadata `
            -Metadata $metadataMatch.data `
            -Platform $Platform

        if ($validation.valid) {
            return [PSCustomObject]@{
                file_name = $Video.Name
                file_path = $Video.FullName
                sha256 = $hash
                record_id = [string]$metadataMatch.data.recordId
                status = "ready_for_upload"
                metadata_path = $metadataMatch.path
                message = "Existing metadata validated."
            }
        }
    }

    # Dezyèm chwa: sous kontni ki bay enfòmasyon verifyab.
    $content = Get-ContentSource `
        -VideoPath $Video.FullName `
        -RecordId $RequestedRecordId

    if ($null -eq $content) {
        $content = [PSCustomObject]@{
            subject = ""
            summary = ""
            record_id = ""
            language = ""
            source = "default"
        }
    }

    $subject = [string]$content.subject
    $summary = [string]$content.summary

    if ([string]::IsNullOrWhiteSpace($subject)) {
        $subject = "KAYA Video | Automatic Publishing"
    }

    if ([string]::IsNullOrWhiteSpace($summary)) {
        $summary = "This video is part of a KAYA-managed digital workflow. Publication metadata is generated automatically. This is a general description and does not claim to identify specific on-screen content."
    }

    $recordId = $RequestedRecordId
    if ([string]::IsNullOrWhiteSpace($recordId)) {
        $recordId = [string]$content.record_id
    }

    if ([string]::IsNullOrWhiteSpace($recordId)) {
        # ID deterministik pou menm videyo a pa resevwa yon nouvo ID chak kouri.
        $recordId = $hash.Substring(0, 16)
    }

    $contentLanguage = $Language
    if ([string]::IsNullOrWhiteSpace($contentLanguage)) {
        $contentLanguage = [string]$content.language
    }

    if ([string]::IsNullOrWhiteSpace($contentLanguage)) {
        $contentLanguage = $Language
    }
    if ([string]::IsNullOrWhiteSpace($contentLanguage)) {
        $contentLanguage = "en"
    }

    Invoke-MetadataGeneration `
        -VideoPath $Video.FullName `
        -Subject $subject `
        -Summary $summary `
        -RecordId $recordId `
        -Language $contentLanguage

    # Verifye si metadata generator la pwodui bon fichye a.
    $metadataMatch = Find-VideoMetadata `
        -VideoPath $Video.FullName `
        -VideoHash $hash `
        -Platform $Platform

    if ($null -eq $metadataMatch) {
        return [PSCustomObject]@{
            file_name = $Video.Name
            file_path = $Video.FullName
            sha256 = $hash
            record_id = $recordId
            status = "metadata_generation_unverified"
            metadata_path = $null
            message = "Matching metadata was not found after generation."
        }
    }

    $validation = Test-VideoMetadata `
        -Metadata $metadataMatch.data `
        -Platform $Platform

    if (!$validation.valid) {
        return [PSCustomObject]@{
            file_name = $Video.Name
            file_path = $Video.FullName
            sha256 = $hash
            record_id = $recordId
            status = "metadata_invalid"
            metadata_path = $metadataMatch.path
            message = $validation.reason
        }
    }

    return [PSCustomObject]@{
        file_name = $Video.Name
        file_path = $Video.FullName
        sha256 = $hash
        record_id = [string]$metadataMatch.data.recordId
        status = "ready_for_upload"
        metadata_path = $metadataMatch.path
        message = "Metadata generated and validated."
    }
}

# =========================================================
# 15. START
# =========================================================

Write-Log `
    -Level "INFO" `
    -Operation "START" `
    -Message "Video publish started. Command=$CommandId Execution=$ExecutionId"

Write-Signal `
    -Status "running" `
    -Progress 5 `
    -Note @{
        message = "Video publish worker initialized."
    }

# =========================================================
# 16. EXECUTION
# =========================================================

try {
    # -----------------------------------------------------
    # LOAD CONFIGURATION
    # -----------------------------------------------------

    Set-Progress 10 "Loading publisher configuration."

    $Config = Read-JsonFile -Path $ConfigPath
    $ReadyPath = Resolve-ConfiguredPath `
        -Value ([string]$Config.paths.ready) `
        -BasePath $PersonalOSRoot

    $PublishedPath = Resolve-ConfiguredPath `
        -Value ([string]$Config.paths.published) `
        -BasePath $PersonalOSRoot

    $MetadataRoot = Resolve-ConfiguredPath `
        -Value ([string]$Config.paths.metadata) `
        -BasePath $PersonalOSRoot

    # Pèmèt fonksyon yo itilize valè ki soti nan konfigirasyon an.
    $script:MetadataRoot = $MetadataRoot
    $script:MetadataGeneratorPath = $MetadataGeneratorPath

    foreach ($path in @($ReadyPath, $PublishedPath, $MetadataRoot)) 
        {
        if (!(Test-Path -LiteralPath $path)) {
            New-Item `
                -ItemType Directory `
                -Path $path `
                -Force | Out-Null
        }
    }

    # -----------------------------------------------------
    # COMMAND OPTIONS
    # -----------------------------------------------------

    $platforms = @("facebook", "youtube")
    $platformProperty = $Command.PSObject.Properties["platform"]
    if ($null -ne $platformProperty -and
        ![string]::IsNullOrWhiteSpace([string]$platformProperty.Value)) {
        $requestedPlatform = ([string]$platformProperty.Value).ToLowerInvariant()
        if ($requestedPlatform -notin @("youtube", "facebook")) {
            throw "UNSUPPORTED_PLATFORM: $requestedPlatform"
        }
        $platforms = @($requestedPlatform)
    }

    $recordId = ""
    $recordIdProperty = $Command.PSObject.Properties["record_id"]
    if ($null -ne $recordIdProperty) {
        $recordId = [string]$recordIdProperty.Value
    }

    $language = [string]$Config.upload.defaultLanguage

    $maxUploads = 1
    if ($null -ne $Config.quota -and $Config.quota.maxUploadsPerRun) {
        $maxUploads = [int]$Config.quota.maxUploadsPerRun
    }

    # Yon command pa ka depase quota santral la. Li ka sèlman mande yon limit pi piti.
    $quotaMaxUploads = $maxUploads
    $maxUploadsProperty = $Command.PSObject.Properties["max_uploads"]
    if ($null -ne $maxUploadsProperty -and
        ![string]::IsNullOrWhiteSpace([string]$maxUploadsProperty.Value)) {
        $requestedMaxUploads = 0
        if (![int]::TryParse([string]$maxUploadsProperty.Value, [ref]$requestedMaxUploads) -or
            $requestedMaxUploads -lt 1) {
            throw "INVALID_MAX_UPLOADS"
        }
        $maxUploads = [Math]::Min($quotaMaxUploads, $requestedMaxUploads)
    }

    if ($maxUploads -lt 1) {
        throw "INVALID_MAX_UPLOADS_OR_QUOTA"
    }

    # -----------------------------------------------------
    # 17.DISCOVERY
    # -----------------------------------------------------

    Set-Progress 20 "Discovering eligible videos."
    $allowedExtensions = @(
        ".mp4", ".mov", ".m4v",
        ".avi", ".mkv", ".webm"
    )

    $candidates = @(
        Get-ChildItem `
            -LiteralPath $ReadyPath `
            -File |
        Where-Object {
            $allowedExtensions -contains $_.Extension.ToLowerInvariant()
        } |
        Sort-Object LastWriteTimeUtc
    )

    if ($candidates.Count -eq 0) {
        $FinalStatus = "no_candidates"
        $FinalMessage = "No eligible video files found."

        $VideoResults = @()
    }
    else {
        $selected = @(
            $candidates |
            Select-Object -First $maxUploads
        )

        $total = $selected.Count * $platforms.Count
        $index = 0

        foreach ($video in $selected) {
            foreach ($platform in $platforms) {
                $index++
                $progress = 25 + [int](35 * ($index - 1) / [Math]::Max(1, $total))
                Set-Progress $progress "Preflight for $platform ($index of $total)."

                try {
                    $PreflightOutput = @(
                        Invoke-VideoPreflight `
                            -Video $video `
                            -Platform $platform `
                            -RequestedRecordId $recordId `
                            -Language $language
                    )

                    # Ignore incidental pipeline output; only accept the
                    # structured preflight object carrying status + file_path.
                    $VideoResult = $PreflightOutput |
                        Where-Object {
                            $null -ne $_ -and
                            $null -ne $_.PSObject.Properties["status"] -and
                            $null -ne $_.PSObject.Properties["file_path"]
                        } |
                        Select-Object -Last 1
                }
                catch {
                    $PreflightOutput = @($_.Exception.Message)
                    $VideoResult = $null
                }

                if ($null -eq $VideoResult -or
                    [string]::IsNullOrWhiteSpace([string]$VideoResult.file_path)) {
                    $preflightDetail = (@($PreflightOutput | ForEach-Object { [string]$_ }) -join " ").Trim()
                    if ([string]::IsNullOrWhiteSpace($preflightDetail)) {
                        $preflightDetail = "PREFLIGHT_RESULT_MISSING_OR_INVALID"
                    }
                    $VideoResult = [PSCustomObject]@{
                        file_name = $video.Name
                        file_path = $video.FullName
                        sha256 = (Get-VideoHash -VideoPath $video.FullName)
                        record_id = $recordId
                        status = "preflight_failed"
                        metadata_path = $null
                        message = $preflightDetail
                    }
                }

                $VideoResult | Add-Member -NotePropertyName platform -NotePropertyValue $platform -Force
                $VideoResults += $VideoResult

                Write-Log -Level "INFO" -Operation "VIDEO_PREFLIGHT_RESULT" -Message "platform=$platform file=$($VideoResult.file_name) status=$($VideoResult.status) detail=$($VideoResult.message)"
             }
         }
     }
    # -----------------------------------------------------
    # 18.PLATFORM UPLOAD (DEFAULT ON; EXPLICIT OPT-OUT)
    # -----------------------------------------------------

    $executeUpload = $true
    $executeUploadProperty = $Command.PSObject.Properties["execute_upload"]

    if ($null -ne $executeUploadProperty) {
        $executeUploadValue = $executeUploadProperty.Value

        if ($executeUploadValue -is [bool]) {
            $executeUpload = [bool]$executeUploadValue
        }
        elseif ([string]$executeUploadValue -match '(?i)^\s*(false|0|no)\s*$') {
            $executeUpload = $false
        }
        elseif ([string]$executeUploadValue -match '(?i)^\s*(true|1|yes)\s*$') {
            $executeUpload = $true
        }
        else {
            throw "INVALID_EXECUTE_UPLOAD_VALUE: $executeUploadValue"
        }
    }

    if ($executeUpload) {
        Write-Log -Level "INFO" -Operation "UPLOAD_MODE" -Message "Platform upload enabled."
    }
    else {
        Write-Log -Level "INFO" -Operation "UPLOAD_MODE" -Message "Preflight-only mode explicitly requested."
    }

    if ($executeUpload) {
        if (!(Test-Path -LiteralPath $UploadAdapterPath -PathType Leaf)) {
            throw "UPLOAD_ADAPTER_NOT_FOUND: $UploadAdapterPath"
        }

        . $UploadAdapterPath
        $ledgerPath = Join-Path $PersonalOSRoot "DATA\media\publisher\upload-ledger.json"
        $ledgerDirectory = Split-Path -Parent $ledgerPath
        if (!(Test-Path -LiteralPath $ledgerDirectory -PathType Container)) {
            New-Item -ItemType Directory -Path $ledgerDirectory -Force | Out-Null
        }

function Get-LedgerRecords {
    param($Node)

    if ($null -eq $Node) {
        return
    }

    if ($Node -is [System.Array]) {
        foreach ($item in $Node) {
            Get-LedgerRecords -Node $item
        }
        return
    }

    $properties = @($Node.PSObject.Properties.Name)
    if (($properties -contains "platform") -and
        ($properties -contains "sha256")) {
         $Node
    }

    foreach ($property in $Node.PSObject.Properties) {
        $value = $property.Value
        if ($null -ne $value -and
            ($value -is [System.Array] -or
             $value -is [System.Management.Automation.PSCustomObject])) {
            Get-LedgerRecords -Node $value
        }
    }
}

$ledger = @()
if (Test-Path -LiteralPath $ledgerPath -PathType Leaf) {
    $ledgerRaw = Get-Content -LiteralPath $ledgerPath -Raw

    if (-not [string]::IsNullOrWhiteSpace($ledgerRaw)) {
        $ledgerParsed = ConvertFrom-Json -InputObject $ledgerRaw
        $ledger = @(Get-LedgerRecords -Node $ledgerParsed)
    }
}

        foreach ($videoResult in $VideoResults) {
            $sourcePath = [string]$videoResult.file_path
            $platform = [string]$videoResult.platform

            if ([string]::IsNullOrWhiteSpace($sourcePath) -and
                ![string]::IsNullOrWhiteSpace([string]$videoResult.file_name)) {
                $sourcePath = Join-Path $ReadyPath ([string]$videoResult.file_name)
                $videoResult.file_path = $sourcePath
            }

            # Pa deplase videyo ki pa pase preflight. Kite l nan ReadyPath pou koreksyon/re-esè.
            if ($videoResult.status -ne "ready_for_upload") {
                Write-Log -Level "WARN" -Operation "VIDEO_RETAINED_FOR_RETRY" -Message "platform=$platform file=$($videoResult.file_name) status=$($videoResult.status) source='$sourcePath' reason='$($videoResult.message)'"
                continue
            }

            $priorEntries = @($ledger | Where-Object {
                ([string]$_.platform -eq $platform) -and
                ([string]$_.sha256 -eq [string]$videoResult.sha256)
            })
            # Yon siksè konfime toujou domine yon ansyen mak upload_unknown.
            $confirmedEntries = @($priorEntries | Where-Object {
                $null -ne $_.upload -and
                ![string]::IsNullOrWhiteSpace([string]$_.upload.platform_id) -and
                [string]$_.status -ne "upload_unknown" -and
                [string]$_.upload.upload_state -ne "upload_unknown"
            })
            $priorUpload = @()
            if ($confirmedEntries.Count -gt 0) {
                $priorUpload = @($confirmedEntries | Select-Object -Last 1)
            }
            elseif ($priorEntries.Count -gt 0) {
                $priorUpload = @($priorEntries | Select-Object -Last 1)
            }

            if ($priorUpload.Count -gt 0 -and
                $null -ne $priorUpload[0].upload -and
                ![string]::IsNullOrWhiteSpace([string]$priorUpload[0].upload.platform_id)) {
                $videoResult.status = "already_uploaded"
                $videoResult | Add-Member -NotePropertyName upload -NotePropertyValue $priorUpload[0].upload -Force
                $videoResult.message = "Matching platform, SHA256 and platform_id already exist in the upload ledger; upload skipped."
                # Finalizasyon fichye a fèt yon sèl fwa apre tout platfòm obligatwa yo reyisi.
                Write-Log -Level "WARN" -Operation "UPLOAD_DUPLICATE_BLOCKED" -Message "$($videoResult.file_name) platform=$platform sha256=$($videoResult.sha256)"
                continue
            }

            if ($priorUpload.Count -gt 0) {
                $priorState = ""
                if ($null -ne $priorUpload[0].upload) {
                    $priorState = [string]$priorUpload[0].upload.upload_state
                }
                if ([string]$priorUpload[0].status -eq "upload_unknown" -or $priorState -eq "upload_unknown") {
                    $videoResult.status = "upload_unknown"
                    $videoResult.message = "A previous upload has an unresolved outcome in the ledger; automatic re-upload is blocked. Reconcile the platform before continuing."
                    Write-Log -Level "ERROR" -Operation "UPLOAD_RECONCILIATION_REQUIRED" -Message "$($videoResult.file_name) platform=$platform sha256=$($videoResult.sha256)"
                    continue
                }
                Write-Log -Level "WARN" -Operation "LEDGER_ENTRY_WITHOUT_ID" -Message "$($videoResult.file_name) has a prior ledger row without a confirmed platform_id; automatic retry is blocked for safety."
                $videoResult.status = "upload_unknown"
                $videoResult.message = "A prior ledger row exists without a confirmed platform ID; reconcile before retrying to prevent duplicates."
                continue
            }

            $uploadResult = $null
            try {
                if (!(Test-Path -LiteralPath ([string]$videoResult.metadata_path) -PathType Leaf)) {
                    throw "UPLOAD_METADATA_NOT_FOUND: $($videoResult.metadata_path)"
                }
                $uploadMetadata = Read-JsonFile -Path ([string]$videoResult.metadata_path)

                # Konfigirasyon an se default la; yon override command klè rete posib.
                $youtubePrivacy = [string]$Config.upload.privacyStatus
                if ([string]::IsNullOrWhiteSpace($youtubePrivacy)) { $youtubePrivacy = "unlisted" }
                $privacyProperty = $Command.PSObject.Properties["youtube_privacy_status"]
                if ($null -ne $privacyProperty -and ![string]::IsNullOrWhiteSpace([string]$privacyProperty.Value)) {
                    $youtubePrivacy = ([string]$privacyProperty.Value).ToLowerInvariant()
                }
                if ($youtubePrivacy -notin @("private", "unlisted", "public")) {
                    throw "INVALID_YOUTUBE_PRIVACY_STATUS: $youtubePrivacy"
                }

                $facebookApiVersion = ""
                if ($null -ne $Config.upload -and
                    ![string]::IsNullOrWhiteSpace([string]$Config.upload.facebookApiVersion)) {
                    $facebookApiVersion = [string]$Config.upload.facebookApiVersion
                }

                $categoryId = "22"
                if (![string]::IsNullOrWhiteSpace([string]$uploadMetadata.categoryId)) {
                    $categoryId = [string]$uploadMetadata.categoryId
                }
                $tags = @()
                if ($null -ne $uploadMetadata.tags) {
                    $tags = @($uploadMetadata.tags | ForEach-Object { [string]$_ })
                }

                $facebookPublished = $true
                if ($null -ne $Config.upload) {
                    $facebookPublishedProperty = $Config.upload.PSObject.Properties["facebookPublished"]
                    if ($null -ne $facebookPublishedProperty) {
                        $facebookPublished = [bool]$facebookPublishedProperty.Value
                    }
                }
                $facebookPublishProperty = $Command.PSObject.Properties["facebook_published"]
                if ($null -ne $facebookPublishProperty) {
                    if ($facebookPublishProperty.Value -is [bool]) {
                        $facebookPublished = [bool]$facebookPublishProperty.Value
                    }
                    else {
                        throw "INVALID_FACEBOOK_PUBLISHED_VALUE: facebook_published must be a JSON boolean."
                    }
                }

                $visibility = "unpublished"
                if ($platform -eq "youtube") { $visibility = $youtubePrivacy }
                elseif ($platform -eq "facebook" -and $facebookPublished) { $visibility = "public" }
                Write-Log -Level "INFO" -Operation "UPLOAD_START" -Message "platform=$platform visibility=$visibility"

                $uploadCommand = Get-Command Invoke-KayaPlatformUpload -ErrorAction Stop
                $supportedUploadParams = $uploadCommand.Parameters
                $uploadArgs = @{
                    Platform = $platform
                    VideoPath = $sourcePath
                    Metadata = $uploadMetadata
                }
                if ($supportedUploadParams.ContainsKey("YouTubePrivacyStatus")) { $uploadArgs.YouTubePrivacyStatus = $youtubePrivacy }
                if ($supportedUploadParams.ContainsKey("FacebookPublished")) { $uploadArgs.FacebookPublished = $facebookPublished }
                if ($supportedUploadParams.ContainsKey("FacebookApiVersion")) { $uploadArgs.FacebookApiVersion = $facebookApiVersion }
                if ($supportedUploadParams.ContainsKey("CategoryId")) { $uploadArgs.CategoryId = $categoryId }
                if ($supportedUploadParams.ContainsKey("Tags")) { $uploadArgs.Tags = $tags }
                
                    $uploadResult = Invoke-KayaPlatformUpload @uploadArgs
                if ($null -eq $uploadResult -or
                    [string]::IsNullOrWhiteSpace([string]$uploadResult.platform_id)) {
                    throw "UPLOAD_RESPONSE_MISSING_PLATFORM_ID"
                }

                $ledgerEntry = [PSCustomObject]@{
                    platform = $platform
                    sha256 = [string]$videoResult.sha256
                    file_name = [string]$videoResult.file_name
                    record_id = [string]$videoResult.record_id
                    upload = $uploadResult
                    recorded_at = (Get-Date).ToUniversalTime().ToString("o")
                }
                $ledger += $ledgerEntry
                Write-JsonFile -Path $ledgerPath -Data @($ledger)
                $videoResult.status = "published"
                $videoResult | Add-Member -NotePropertyName upload -NotePropertyValue $uploadResult -Force
                $videoResult.message = "Platform accepted the upload and its ID was recorded in the ledger. Finalization waits for all required platforms."

                Write-Log -Level "INFO" -Operation "UPLOAD_CONFIRMED" -Message "platform=$platform platform_id=$($uploadResult.platform_id) visibility=$visibility"
            }
            catch {
                $uploadError = $_.Exception.Message
                # Si platfòm nan deja retounen yon ID, men ledger/finalization pa fini, pa re-upload.
                $platformAlreadyAccepted = ($null -ne $uploadResult -and
                    ![string]::IsNullOrWhiteSpace([string]$uploadResult.platform_id))
                # Yon timeout/erè koneksyon ka rive apre platfòm nan resevwa videyo a. Pa make failed ni re-upload otomatikman.
                if ($platformAlreadyAccepted -or
                    $uploadError -match '(?i)UPLOAD_RESULT_UNCERTAIN|WebException|timeout|timed out|connection|network|transport|reset|unexpected end|closed|aborted|response was lost|UPLOAD_RESPONSE_MISSING_PLATFORM_ID') {
                    $videoResult.status = "upload_unknown"
                    $videoResult.message = "UPLOAD_OUTCOME_UNCERTAIN: $uploadError. Source retained at '$sourcePath'. Reconcile the platform before any retry."
                    try {
                        $unknownEntry = [PSCustomObject]@{
                            platform = $platform
                            sha256 = [string]$videoResult.sha256
                            file_name = [string]$videoResult.file_name
                            record_id = [string]$videoResult.record_id
                            status = "upload_unknown"
                            upload = [PSCustomObject]@{ upload_state = "upload_unknown"; platform_id = $(if ($platformAlreadyAccepted) { [string]$uploadResult.platform_id } else { "" }); error = $uploadError }
                            recorded_at = (Get-Date).ToUniversalTime().ToString("o")
                        }
                        $ledger += $unknownEntry
                        Write-JsonFile -Path $ledgerPath -Data @($ledger)
                    }
                    catch {
                        Write-Log -Level "ERROR" -Operation "UNKNOWN_LEDGER_WRITE_FAILED" -Message "$($videoResult.file_name) platform=$platform : $($_.Exception.Message)"
                    }
                    Write-Log -Level "ERROR" -Operation "UPLOAD_STATUS_UNKNOWN" -Message "platform=$platform file=$($videoResult.file_name) source='$sourcePath' error='$uploadError'"
                }
                else {
                    $videoResult.status = "failed"
                    $videoResult.message = $uploadError
                    Write-Log -Level "ERROR" -Operation "UPLOAD_FAILED" -Message "platform=$platform file=$($videoResult.file_name) source='$sourcePath' error='$uploadError'"
                    # Erè adapter/config/metadata/API pa prèv videyo a domaje oswa rejte.
                    # Pa kreye ni itilize publish_failed isit la: kenbe videyo a nan output.
                    if (Test-Path -LiteralPath $sourcePath -PathType Leaf) {
                        Write-Log -Level "WARN" -Operation "VIDEO_RETAINED_FOR_RETRY" -Message "platform=$platform file=$($videoResult.file_name) source='$sourcePath' status=$($videoResult.status) reason='$uploadError'"
                    }
                }
            }
        }

    # -----------------------------------------------------
    # 19.FINAL
    # -----------------------------------------------------

        # Finalize only when every required platform has a confirmed success.
        if ($executeUpload) {
            $videoGroups = @($VideoResults | Group-Object -Property sha256)
            foreach ($videoGroup in $videoGroups) {
                $groupResults = @($videoGroup.Group)
                $requiredPlatforms = @($platforms)
                $requiredResults = @($groupResults | Where-Object { $requiredPlatforms -contains [string]$_.platform })
                if ($requiredResults.Count -ne $requiredPlatforms.Count) { continue }
                $allPlatformsSucceeded = @($requiredResults | Where-Object { $_.status -notin @("published", "already_uploaded") }).Count -eq 0
                if (!$allPlatformsSucceeded) { continue }

                $sourcePath = [string]$requiredResults[0].file_path
                if (!(Test-Path -LiteralPath $sourcePath -PathType Leaf)) {
                    # If already moved by a previous interrupted run, don't treat that as upload failure.
                    continue
                }
                try {
                    $finalPath = Move-VideoToOutcome -VideoPath $sourcePath -DestinationDirectory $PublishedPath
                    foreach ($resultItem in $requiredResults) {
                        $resultItem | Add-Member -NotePropertyName final_path -NotePropertyValue $finalPath -Force
                        $resultItem | Add-Member -NotePropertyName finalized -NotePropertyValue $true -Force
                        $resultItem.file_path = $finalPath
                    }
                    Write-Log -Level "INFO" -Operation "ALL_REQUIRED_UPLOADS_ACCEPTED" -Message "$([System.IO.Path]::GetFileName($finalPath)) platforms=$($platforms -join ',') moved to published."
                }
                catch {
                    foreach ($resultItem in $requiredResults) {
                        $resultItem.status = "published_move_failed"
                        $resultItem | Add-Member -NotePropertyName finalization_error -NotePropertyValue $_.Exception.Message -Force
                    }
                    Write-Log -Level "ERROR" -Operation "PUBLISHED_MOVE_ERROR" -Message "$($requiredResults[0].file_name): $($_.Exception.Message)"
                }
            }
        }

        $readyCount = @(
            $VideoResults |
            Where-Object { $_.status -eq "ready_for_upload" }
        ).Count

        $insufficientCount = @(
            $VideoResults |
            Where-Object { $_.status -eq "insufficient_content" }
        ).Count

        $invalidCount = @(
            $VideoResults |
            Where-Object {
                $_.status -in @(
                    "metadata_invalid",
                    "metadata_generation_unverified",
                    "metadata_generation_failed"
                )
            }
        ).Count

        $uploadedCount = @($VideoResults | Where-Object { $_.status -eq "published" }).Count
        $alreadyUploadedCount = @($VideoResults | Where-Object { $_.status -eq "already_uploaded" }).Count
        $successfulPlatformCount = $uploadedCount + $alreadyUploadedCount
        $failedUploadCount = @($VideoResults | Where-Object { $_.status -in @("failed", "published_move_failed") }).Count
        $unknownUploadCount = @($VideoResults | Where-Object { $_.status -eq "upload_unknown" }).Count
        $nonSuccessCount = @($VideoResults | Where-Object { $_.status -notin @("published", "already_uploaded") }).Count

        if ($unknownUploadCount -gt 0) {
            $FinalStatus = "upload_unknown"
            $FinalMessage = "At least one upload has an ambiguous result. Its source file remains in ready for reconciliation; do not re-upload automatically."
        }
        elseif ($successfulPlatformCount -gt 0 -and $nonSuccessCount -gt 0) {
            $FinalStatus = "partial_failure"
            $FinalMessage = "At least one platform operation succeeded while another required platform operation did not. Source video remains in ready unless all required platforms succeeded."
        }
        elseif ($failedUploadCount -gt 0) {
            $FinalStatus = "failed"
            $FinalMessage = "Publication failed for one or more platform operations; source videos remain in the ready folder unless every required platform succeeded."
        }
        elseif ($successfulPlatformCount -gt 0) {
            $FinalStatus = "published"
            $FinalMessage = "All required platform operations have accepted the upload and the source video was finalized. This does not independently verify public visibility or completed transcoding."
        }
        elseif ($readyCount -gt 0) {
            $FinalStatus = "ready_for_upload"
            $FinalMessage = "Preflight passed. No platform upload was performed; set execute_upload=true to opt in."
        }
        elseif ($insufficientCount -gt 0) {
            $FinalStatus = "insufficient_content"
            $FinalMessage = "Trusted content information is missing."
        }
        elseif ($invalidCount -gt 0) {
            if (@($VideoResults | Where-Object { $_.status -eq "metadata_generation_failed" }).Count -gt 0) {
                $FinalStatus = "metadata_generation_failed"
                $FinalMessage = "Default metadata generation failed for one or more videos."
            }
            else {
                $FinalStatus = "metadata_invalid"
                $FinalMessage = "Metadata did not pass validation."
            }
        }
        else {
            $FinalStatus = "preflight_incomplete"
            $FinalMessage = "No video completed preflight."
        }
    }

    # -----------------------------------------------------
    # 20.FINAL BUSINESS RESULT
    # -----------------------------------------------------

    Set-Progress 95 "Writing final result."

    $FinalResult = [ordered]@{
        worker      = $script:WorkerName
        version     = $script:ScriptVersion
        command_id  = $CommandId
        execution_id = $ExecutionId

        status = $FinalStatus
        message = $FinalMessage
        platforms = $platforms

        candidates = $candidates.Count
        processed = $VideoResults.Count
        summary = [ordered]@{
            published = @($VideoResults | Where-Object { $_.status -eq "published" }).Count
            already_uploaded = @($VideoResults | Where-Object { $_.status -eq "already_uploaded" }).Count
            failed = @($VideoResults | Where-Object { $_.status -eq "failed" }).Count
            upload_unknown = @($VideoResults | Where-Object { $_.status -eq "upload_unknown" }).Count
            preflight_not_ready = @($VideoResults | Where-Object { $_.status -notin @("ready_for_upload", "published", "already_uploaded", "failed", "upload_unknown") }).Count
        }
        videos = $VideoResults

        started_at = $StartedAt
        completed_at = (
            Get-Date
        ).ToUniversalTime().ToString("o")
    }

    # Rezilta a ale nan KAYA RUNTIME STATE.
    Write-JsonFile `
        -Path $ResultPath `
        -Data $FinalResult

    foreach ($resultItem in $VideoResults) {
        Write-Log `
            -Level "INFO" `
            -Operation "PLATFORM_RESULT" `
            -Message "platform=$($resultItem.platform) file=$($resultItem.file_name) status=$($resultItem.status) detail=$($resultItem.message)"
    }

    Write-Log `
        -Level "INFO" `
        -Operation "FINAL_SUMMARY" `
        -Message "status=$FinalStatus processed=$($VideoResults.Count) published=$($FinalResult.summary.published) failed=$($FinalResult.summary.failed) upload_unknown=$($FinalResult.summary.upload_unknown)"

    Write-Log `
        -Level "INFO" `
        -Operation "COMPLETED" `
        -Message "$ExecutionId => $FinalStatus"

    # Eta execution lan diferan ak rezilta biznis la.
    Write-Signal `
        -Status "completed" `
        -Progress 100 `
        -Result $FinalResult `
        -Note @{
            message = "Worker execution completed."
            business_status = $FinalStatus
        }
}
catch {
    $errorMessage = $_.Exception.Message

    $FinalStatus = "failed"
    $FinalMessage = $errorMessage

    Write-Log `
        -Level "ERROR" `
        -Operation "FAILED" `
        -Message $errorMessage

    $FinalResult = [ordered]@{
        worker      = $script:WorkerName
        version     = $script:ScriptVersion
        command_id  = $CommandId
        execution_id = $ExecutionId

        status = "failed"
        message = $errorMessage

        started_at = $StartedAt
        completed_at = (Get-Date).ToUniversalTime().ToString("o")
    }

    try {
        Write-JsonFile `
            -Path $ResultPath `
            -Data $FinalResult
    }
    catch {
        Write-Log `
            -Level "ERROR" `
            -Operation "RESULT_WRITE_FAILED" `
            -Message $_.Exception.Message
    }

    Write-Signal `
        -Status "failed" `
        -Progress 100 `
        -Result $FinalResult `
        -Note @{
            message = "Worker execution failed."
            reason = $errorMessage
    }
}