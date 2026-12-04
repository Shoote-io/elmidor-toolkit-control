
# =========================================================
# ELMIDOR NEXUS â€” INSTALLER ENGINE
# SMART SIGNAL-AWARE INSTALLER WORKER
# =========================================================

param(
    [string]$CommandFile,
    [string]$ExecutionId
)

$ErrorActionPreference = 'Stop'
$Utf8NoBom = New-Object System.Text.UTF8Encoding($false)
$ScriptVersion = '1.0.0'
$ScriptName    = 'installer.engine'

# =========================================================
# CONTEXT
# =========================================================

$Context = Get-Content -Raw `
    $env:NEXUS_CONTEXT_PATH |
    ConvertFrom-Json

$Root = $Context.PATHS.ROOT

# =========================================================
# COMMAND
# =========================================================

if (!(Test-Path $CommandFile)) {
    throw "COMMAND_FILE_NOT_FOUND"
}

$Command = Get-Content `
    -Raw `
    $CommandFile |
    ConvertFrom-Json

if (
    [string]::IsNullOrWhiteSpace(
        $Command.command_id
    )
) {
    throw "MISSING_COMMAND_ID"
}

if (
    [string]::IsNullOrWhiteSpace(
        $ExecutionId
    )
) {
    throw "MISSING_EXECUTION_ID"
}

# =========================================================
# PATHS
# =========================================================

$BusSignalsPath = Join-Path `
    $Root `
    "RUNTIME\BUS\signals"

$LogPath = Join-Path `
    $Root `
    "RUNTIME\LOGS\installer.log"

$ContractPath = Join-Path `
    $Root `
    "NEXUS\CONTRACTS\workers\install.contract.json"

# =========================================================
# INIT
# =========================================================

@(
    $BusSignalsPath,
    (Split-Path $LogPath)
) | ForEach-Object {

    New-Item `
        -ItemType Directory `
        -Path $_ `
        -Force |
        Out-Null
}

# =========================================================
# LOG
# =========================================================

function Log($lvl,$op,$msg){

    $line =
        "[$(Get-Date -Format o)][$lvl][INSTALLER][$op] $msg"

    Write-Host $line

    Add-Content `
        -Path $LogPath `
        -Value $line
}

$Target = $null
$Extension = $null
$ArtifactName = $null
$DownloadUrl = $null
$TargetPath = $null
$ArtifactSize = $null
$AllowOverwrite = $null

# =========================================================
# SIGNAL
# =========================================================

function Write-Signal {

    param(
        [string]$Status,
        [int]$Progress = 0,
        [string]$Message = $null,
        [string]$Error = $null,
        [string]$Reason = $null,
        [object]$Result = $null,
        [object]$Artifact = $null
    )

    $payload = [ordered]@{

        command_id =
            $Command.command_id

        execution_id =
            $ExecutionId

        phase =
            "worker"

        engine =
            "installer"

        worker =
            "installer.engine"

        status =
            $Status

        progress =
            $Progress

        message =
            $Message

        error =
            $Error

        reason =
            $Reason

        result =
            $Result

        artifact =
            $Artifact

        timestamp =
            (Get-Date).ToUniversalTime().ToString("o")
    }

    $file = Join-Path `
        $BusSignalsPath `
        "$ExecutionId.worker.json"

    $payload |
        ConvertTo-Json -Depth 20 |
        Set-Content `
            -Path $file `
            -Encoding UTF8
}

# =========================================================
# START
# =========================================================

$Script:ExecutionStartedAt =
    (Get-Date).ToUniversalTime()

Log `
    "INFO" `
    "START" `
    "Installer engine started"

Write-Signal `
    -Status "started" `
    -Progress 1 `
    -Message "Installer started"

# =========================================================
# EXECUTION
# =========================================================

$ArtifactContext = $null

try {

    # =====================================================
    # CONTRACT
    # =====================================================

    if (!(Test-Path $ContractPath)) {

        throw "INSTALL_CONTRACT_NOT_FOUND"
    }

    $Contract = Get-Content `
        -Raw `
        $ContractPath |
        ConvertFrom-Json

    if (
        [string]::IsNullOrWhiteSpace(
            $Contract.install.base_url
        )
    ) {

        throw "INSTALL_BASE_URL_MISSING"
    }

    $BaseUrl =
        $Contract.install.base_url.TrimEnd("/")

    # =====================================================
    # RESOLVE TARGET
    # =====================================================

    $Target = $Command.target

    if (
        [string]::IsNullOrWhiteSpace($Target)
    ) {

        $Target =
            $Command.payload.arguments.target
    }

    if (
        [string]::IsNullOrWhiteSpace($Target)
    ) {

        throw "MISSING_TARGET"
    }

    # =====================================================
    # RESOLVE EXTENSION
    # =====================================================

    $Extension = $Command.extension

    if (
        [string]::IsNullOrWhiteSpace($Extension)
    ) {

        $Extension =
            $Command.payload.arguments.extension
    }

    if (
        [string]::IsNullOrWhiteSpace($Extension)
    ) {

        throw "MISSING_EXTENSION"
    }

    # Remove accidental leading dot.
    $Extension =
        $Extension.TrimStart(".")

    # =====================================================
    # ARTIFACT
    # =====================================================

    $ArtifactName =
        "$Target.$Extension"

    $DownloadUrl =
        "$BaseUrl/$ArtifactName"

    # =====================================================
    # TARGET PATH
    # =====================================================

    $TargetPathRelative =
        $Command.target_path

    if (
        [string]::IsNullOrWhiteSpace(
            $TargetPathRelative
        )
    ) {

        $TargetPathRelative =
            Join-Path `
                "RUNTIME\TEMP\downloads" `
                $ArtifactName
    }

    $TargetPath =
        Join-Path `
            $Root `
            $TargetPathRelative

    $Parent =
        Split-Path `
            $TargetPath `
            -Parent

    if (!(Test-Path $Parent)) {

        New-Item `
            -ItemType Directory `
            -Path $Parent `
            -Force |
            Out-Null
    }

    # =====================================================
    # RESOLUTION LOG
    # =====================================================

    Log `
        "INFO" `
        "ARTIFACT" `
        "Name=$ArtifactName"

    Log `
        "INFO" `
        "URL" `
        "Artifact=$DownloadUrl"

    # =====================================================
    # OVERWRITE POLICY
    # =====================================================

    $AllowOverwrite = $true

    if (
        $null -ne $Contract.install.allow_overwrite
    ) {

        $AllowOverwrite =
            [bool]$Contract.install.allow_overwrite
    }

    if (
        (Test-Path $TargetPath) -and
        (!$AllowOverwrite)
    ) {

        throw "TARGET_EXISTS_OVERWRITE_DISABLED"
    }

    # =====================================================
    # DOWNLOAD
    # =====================================================

    Write-Signal `
        -Status "running" `
        -Progress 25 `
        -Message "Downloading artifact"

    Invoke-WebRequest `
        -Uri $DownloadUrl `
        -OutFile $TargetPath

$ArtifactContext = [ordered]@{

    target = $Target
    extension = $Extension
    name = $ArtifactName
    url = $DownloadUrl
    target_path = $TargetPath
    allow_overwrite = $AllowOverwrite
    size = $null
}

    # =====================================================
    # VERIFY DOWNLOAD
    # =====================================================

    if (!(Test-Path $TargetPath)) {

        throw "DOWNLOAD_ARTIFACT_NOT_FOUND"
    }

    $Artifact =
        Get-Item `
            -LiteralPath $TargetPath

    if ($Artifact.Length -le 0) {

        throw "DOWNLOAD_ARTIFACT_EMPTY"
    }

    $Size =
        $Artifact.Length

$ArtifactContext.size =
    $Artifact.Length

    Log `
        "INFO" `
        "DOWNLOADED" `
        "Path=$TargetPath Size=$Size"

    # =====================================================
    # APPLY
    # =====================================================

    Write-Signal `
        -Status "running" `
        -Progress 80 `
        -Message "Artifact downloaded"

    # =====================================================
    # SUCCESS
    # =====================================================

Write-Signal `
    -Status "completed" `
    -Progress 100 `
    -Message "Install completed" `
    -Result @{
        success = $true
        artifact_name = $ArtifactName
        target_path = $TargetPath
        size = $ArtifactSize
    } `
    -Artifact $ArtifactContext

    Log `
        "INFO" `
        "DONE" `
        "$($Command.command_id) = execution $ExecutionId"

}
catch {

    $ErrorMessage =
        $_.Exception.Message

    Write-Signal `
        -Status "failed" `
        -Progress 25 `
        -Message "Install failed" `
        -Error "WORKER_FAILURE" `
        -Reason $ErrorMessage `
        -Artifact $ArtifactName

    Log `
        "DEBUG" `
        "FAILED" `
        "$ExecutionId = $ErrorMessage"
}