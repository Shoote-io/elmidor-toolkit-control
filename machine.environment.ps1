param(
    [string]$CommandFile,
    [string]$ExecutionId
)

$ErrorActionPreference = "Stop"
Set-StrictMode -Version Latest

# ============================================================
# MACHINE ENVIRONMENT WORKER
#
# Purpose:
#   Prepare the Windows machine with globally available
#   capabilities required by KAYA services.
#
# Managed capabilities:
#   - Python
#   - FFmpeg
#   - ImageMagick
#
# Design:
#   - No application/vendor name in machine install paths
#   - No hardcoded tool versions
#   - Discover current stable release at runtime
#   - Install machine-wide
#   - Add executable locations to MACHINE PATH
#   - Verify after installation
#   - One bounded execution per Nexus command
#   - Safe user-scope fallback when not elevated
# ============================================================

# ============================================================
# NEXUS CONTEXT
# ============================================================

$ContextPath = $env:NEXUS_CONTEXT_PATH

if ([string]::IsNullOrWhiteSpace($ContextPath)) {
    throw "MISSING_NEXUS_CONTEXT_PATH"
}

if (!(Test-Path -LiteralPath $ContextPath)) {
    throw "CONTEXT_NOT_FOUND"
}

$Context = Get-Content `
    -LiteralPath $ContextPath `
    -Raw |
    ConvertFrom-Json

$NexusRoot = $Context.PATHS.ROOT

if ([string]::IsNullOrWhiteSpace($NexusRoot)) {
    throw "MISSING_NEXUS_ROOT"
}

if ([string]::IsNullOrWhiteSpace($CommandFile)) {
    throw "MISSING_COMMAND_FILE"
}

if (!(Test-Path -LiteralPath $CommandFile)) {
    throw "COMMAND_FILE_NOT_FOUND"
}

$Command = Get-Content `
    -LiteralPath $CommandFile `
    -Raw |
    ConvertFrom-Json

if ([string]::IsNullOrWhiteSpace($Command.command_id)) {
    throw "MISSING_COMMAND_ID"
}

$CommandId = [string]$Command.command_id

if ([string]::IsNullOrWhiteSpace($ExecutionId)) {
    $ExecutionId = [guid]::NewGuid().ToString()
}

# ============================================================
# RUNTIME
# ============================================================

$SignalDirectory = Join-Path `
    $NexusRoot `
    "RUNTIME\BUS\signals"

$StateDirectory = Join-Path `
    $NexusRoot `
    "RUNTIME\STATE"

$LogDirectory = Join-Path `
    $NexusRoot `
    "RUNTIME\LOGS"

$LogPath = Join-Path `
    $LogDirectory `
    "environment.log"

$SignalPath = Join-Path `
    $SignalDirectory `
    "$ExecutionId.worker.json"

New-Item -ItemType Directory -Force -Path $SignalDirectory | Out-Null
New-Item -ItemType Directory -Force -Path $StateDirectory | Out-Null
New-Item -ItemType Directory -Force -Path $LogDirectory | Out-Null

# ============================================================
# MACHINE-GLOBAL LOCATIONS
#
# IMPORTANT:
# These are Windows machine locations.
# Nothing here depends on KAYA/NEXUS/Personal OS naming.
# ============================================================

$ProgramFiles = [Environment]::GetFolderPath("ProgramFiles")

if ([string]::IsNullOrWhiteSpace($ProgramFiles)) {
    throw "PROGRAM_FILES_NOT_FOUND"
}

$FFmpegRoot = Join-Path `
    $ProgramFiles `
    "FFmpeg"

$ImageMagickRoot = Join-Path `
    $ProgramFiles `
    "ImageMagick"

# ============================================================
# OFFICIAL SOURCE DISCOVERY
# ============================================================

$PythonWindowsPage =
    "https://www.python.org/downloads/windows/"

$PythonReleaseBase =
    "https://www.python.org"

$FFmpegReleaseUrl =
    "https://www.gyan.dev/ffmpeg/builds/ffmpeg-release-essentials.zip"

$ImageMagickWindowsReleasePage =
    "https://imagemagick.org/download/"

# ============================================================
# LOGGING
# ============================================================

function Write-EnvironmentLog {
    param(
        [string]$Level,
        [string]$Operation,
        [string]$Message
    )

    $Timestamp = (
        Get-Date
    ).ToUniversalTime().ToString("o")

    $Line =
        "[$Timestamp][$Level][MACHINE.ENVIRONMENT][$Operation] $Message"

    Add-Content `
        -LiteralPath $LogPath `
        -Value $Line

    Write-Host $Line
}

function Test-IsAdministrator {

    $Identity = [Security.Principal.WindowsIdentity]::GetCurrent()

    $Principal = New-Object `
        Security.Principal.WindowsPrincipal `
        $Identity

    return $Principal.IsInRole(
        [Security.Principal.WindowsBuiltInRole]::Administrator
    )
}

# ============================================================
# NEXUS SIGNAL
# ============================================================

function Write-NexusSignal {
    param(
        [string]$Status,
        [int]$Progress,
        [object]$Note = $null,
        [object]$Result = $null
    )

    $Payload = [ordered]@{
        command_id = $CommandId
        phase      = "worker"
        engine     = "machine.environment"
        status     = $Status
        progress   = $Progress
        note       = $Note
        result     = $Result
        timestamp  = (
            Get-Date
        ).ToUniversalTime().ToString("o")
    }

    $Payload |
        ConvertTo-Json -Depth 20 |
        Set-Content `
            -LiteralPath $SignalPath `
            -Encoding UTF8
}

# ============================================================
# MACHINE STATE
# ============================================================

function Write-MachineState {
    param(
        [string]$Status,
        [object]$Capabilities,
        [object]$Sources = $null
    )

    $State = [ordered]@{
        worker       = "machine.environment"
        command_id   = $CommandId
        execution_id = $ExecutionId
        machine      = $env:COMPUTERNAME
        status       = $Status
        capabilities = $Capabilities
        sources      = $Sources
        timestamp    = (
            Get-Date
        ).ToUniversalTime().ToString("o")
    }

    $StatePath = Join-Path `
        $StateDirectory `
        "machine.environment.json"

    $State |
        ConvertTo-Json -Depth 30 |
        Set-Content `
            -LiteralPath $StatePath `
            -Encoding UTF8
}

$IsAdmin = Test-IsAdministrator

Write-EnvironmentLog `
    "INFO" `
    "PRIVILEGE" `
    "Administrator=$IsAdmin"

if ($IsAdmin) {

    Write-EnvironmentLog `
        "INFO" `
        "PRIVILEGE" `
        "Using machine-wide installation"

}
else {

    Write-EnvironmentLog `
        "WARN" `
        "PRIVILEGE" `
        "Not elevated. Using user-scope installation"
}

# ============================================================
# HTTP
# ============================================================

function Get-WebText {
    param(
        [string]$Uri
    )

    Write-EnvironmentLog `
        "INFO" `
        "DISCOVERY" `
        "Reading $Uri"

    return (
        Invoke-WebRequest `
            -Uri $Uri `
            -UseBasicParsing `
            -Headers @{
                "User-Agent" = "Mozilla/5.0"
            }
    ).Content
}

function Download-File {
    param(
        [string]$Uri,
        [string]$Destination
    )

    Write-EnvironmentLog `
        "INFO" `
        "DOWNLOAD" `
        "Downloading $Uri"

    Invoke-WebRequest `
        -Uri $Uri `
        -OutFile $Destination `
        -UseBasicParsing `
        -Headers @{
            "User-Agent" = "Mozilla/5.0"
        }
}

# ============================================================
# VERSION
# ============================================================

function Convert-ToVersion {
    param(
        [string]$Value
    )

    if ([string]::IsNullOrWhiteSpace($Value)) {
        return [version]"0.0.0"
    }

    $Match = [regex]::Match(
        $Value,
        "\d+(?:\.\d+){1,3}"
    )

    if (!$Match.Success) {
        return [version]"0.0.0"
    }

    try {
        return [version]$Match.Value
    }
    catch {
        return [version]"0.0.0"
    }
}

# ============================================================
# PYTHON
#
# Discover latest stable Windows release from Python.org.
# No Python version is hardcoded.
# ============================================================

function Get-LatestPythonInstaller {

    $Html = Get-WebText `
        -Uri $PythonWindowsPage

    $Matches = [regex]::Matches(
        $Html,
        'href=["''](?<url>[^"'']*python-[0-9]+\.[0-9]+\.[0-9]+-amd64\.exe)["'']'
    )

    if ($Matches.Count -eq 0) {
        throw "PYTHON_WINDOWS_INSTALLER_NOT_FOUND"
    }

    $Candidates = foreach ($Match in $Matches) {

        $Url = $Match.Groups["url"].Value

        if ($Url.StartsWith("/")) {
            $Url = "$PythonReleaseBase$Url"
        }

        $Name = Split-Path `
            $Url `
            -Leaf

        $VersionMatch = [regex]::Match(
            $Name,
            "python-([0-9]+\.[0-9]+\.[0-9]+)-amd64"
        )

        if (!$VersionMatch.Success) {
            continue
        }

        [pscustomobject]@{
            Url = $Url
            FileName = $Name
            Version = (
                Convert-ToVersion `
                    $VersionMatch.Groups[1].Value
            )
        }
    }

    $Selected = $Candidates |
        Sort-Object Version -Descending |
        Select-Object -First 1

    if ($null -eq $Selected) {
        throw "PYTHON_STABLE_INSTALLER_NOT_RESOLVED"
    }

    return $Selected
}

# ============================================================
# PYTHON DETECTION
# ============================================================

function Get-PythonCapability {

    $Candidates = @()

    $Command = Get-Command `
        python.exe `
        -ErrorAction SilentlyContinue

    if ($null -ne $Command) {
        $Candidates += $Command.Source
    }

    $Command = Get-Command `
        py.exe `
        -ErrorAction SilentlyContinue

    if ($null -ne $Command) {
        $Candidates += $Command.Source
    }

    $Candidates = @(
        $Candidates |
    Where-Object {
        ![string]::IsNullOrWhiteSpace($_)
    } |
    Select-Object -Unique
    )
    foreach ($Path in $Candidates) {

        try {

            $Output = & $Path --version 2>&1

            $Text = (
                $Output |
                Out-String
            ).Trim()

            $VersionMatch = [regex]::Match(
                $Text,
                "Python\s+([0-9]+\.[0-9]+\.[0-9]+)"
            )

            if (!$VersionMatch.Success) {
                continue
            }

            $Version = Convert-ToVersion `
                $VersionMatch.Groups[1].Value

            return [pscustomobject]@{
                available = $true
                path      = $Path
                version   = $Version.ToString()
                version_object = $Version
            }
        }
        catch {
        }
    }

    return [pscustomobject]@{
        available = $false
        path      = $null
        version   = $null
        version_object = [version]"0.0.0"
    }
}

# ============================================================
# FFMPEG DETECTION
# ============================================================

function Get-FFmpegCapability {

    $Command = Get-Command `
        ffmpeg.exe `
        -ErrorAction SilentlyContinue

    if ($null -eq $Command) {

        return [pscustomobject]@{
            available = $false
            path      = $null
            version   = $null
            version_object = [version]"0.0.0"
        }
    }

    try {

        $Output = & $Command.Source -version 2>&1

        $Text = (
            $Output |
            Select-Object -First 1
        ).ToString()

        $Match = [regex]::Match(
            $Text,
            "ffmpeg version\s+([0-9]+\.[0-9]+(?:\.[0-9]+)?)"
        )

        if (!$Match.Success) {
            throw "FFMPEG_VERSION_NOT_READ"
        }

        $Version = Convert-ToVersion `
            $Match.Groups[1].Value

        return [pscustomobject]@{
            available = $true
            path      = $Command.Source
            version   = $Version.ToString()
            version_object = $Version
        }
    }
    catch {

        return [pscustomobject]@{
            available = $false
            path      = $Command.Source
            version   = $null
            version_object = [version]"0.0.0"
        }
    }
}

# ============================================================
# IMAGEMAGICK DETECTION
# ============================================================

function Get-ImageMagickCapability {

    $Candidates = @()

    $Command = Get-Command `
        magick.exe `
        -ErrorAction SilentlyContinue

    if ($null -ne $Command) {
        $Candidates += $Command.Source
    }

    if (-not [string]::IsNullOrWhiteSpace($env:ProgramFiles)) {

        $Candidate =
            Join-Path `
                $env:ProgramFiles `
                "ImageMagick\magick.exe"

        if (Test-Path -LiteralPath $Candidate) {
            $Candidates += $Candidate
        }
    }

    if (-not [string]::IsNullOrWhiteSpace($env:LOCALAPPDATA)) {

        $Candidate =
            Join-Path `
                $env:LOCALAPPDATA `
                "NexusTools\ImageMagick\magick.exe"

        if (Test-Path -LiteralPath $Candidate) {
            $Candidates += $Candidate
        }
    }

    # IMPORTANT:
    # Always force an array so .Count is safe under StrictMode.
    $Candidates = @(
        $Candidates |
        Where-Object {
            ![string]::IsNullOrWhiteSpace($_)
        } |
        Select-Object -Unique
    )

    if ($Candidates.Count -eq 0) {

        return [pscustomobject]@{
            available      = $false
            path           = $null
            version        = $null
            version_object = [version]"0.0.0"
        }
    }

    foreach ($Candidate in $Candidates) {

        try {

            $Output =
                & $Candidate `
                    "-version" `
                    2>&1

            $Text = (
                $Output |
                Select-Object -First 1
            ).ToString()

            $Match =
                [regex]::Match(
                    $Text,
                    "ImageMagick\s+([0-9]+\.[0-9]+\.[0-9]+)"
                )

            if (!$Match.Success) {
                continue
            }

            $Version =
                Convert-ToVersion `
                    $Match.Groups[1].Value

            return [pscustomobject]@{
                available      = $true
                path           = $Candidate
                version        = $Version.ToString()
                version_object = $Version
            }
        }
        catch {
            continue
        }
    }

    return [pscustomobject]@{
        available      = $false
        path           = $null
        version        = $null
        version_object = [version]"0.0.0"
    }
}

# ============================================================
# IMAGEMAGICK LATEST WINDOWS INSTALLER
#
# Discover the latest stable 64-bit Q16-HDRI Windows installer
# from the official ImageMagick download page.
# No release number is hardcoded.
# ============================================================

function Get-LatestImageMagickInstaller {

    $Html = Get-WebText `
        -Uri $ImageMagickWindowsReleasePage

    # ImageMagick currently publishes installers using names such as:
    # ImageMagick-7.1.2-32-Q16-HDRI-x64-dll.exe
    # Keep discovery data-driven so a future release does not require
    # a script edit.
    $Matches = [regex]::Matches(
        $Html,
        'href=["''](?<url>[^"'']*ImageMagick-(?<base>\d+\.\d+\.\d+)-(?<build>\d+)-Q16-HDRI-x64-dll\.exe)["'']',
        [System.Text.RegularExpressions.RegexOptions]::IgnoreCase
    )

    if ($Matches.Count -eq 0) {
        throw "IMAGEMAGICK_WINDOWS_INSTALLER_NOT_FOUND"
    }

    $Candidates = foreach ($Match in $Matches) {

        $Url = $Match.Groups['url'].Value

        if ($Url.StartsWith('/')) {
            $Url = "https://imagemagick.org$Url"
        }
        elseif (!$Url.StartsWith('http://') -and !$Url.StartsWith('https://')) {
            $Url = "https://imagemagick.org/$($Url.TrimStart('/'))"
        }

        $BaseVersion = $Match.Groups['base'].Value
        $Build = [int]$Match.Groups['build'].Value

        [pscustomobject]@{
            Url        = $Url
            FileName   = $Match.Groups['url'].Value | Split-Path -Leaf
            BaseVersion = $BaseVersion
            Build      = $Build
            Version    = Convert-ToVersion $BaseVersion
        }
    }

    $Selected = $Candidates |
        Sort-Object @{Expression='Version';Descending=$true}, @{Expression='Build';Descending=$true} |
        Select-Object -First 1

    if ($null -eq $Selected) {
        throw "IMAGEMAGICK_STABLE_INSTALLER_NOT_RESOLVED"
    }

    return $Selected
}

function Get-ImageMagickInstallRoot {

    if (Test-IsAdministrator) {
        return Join-Path `
            $env:ProgramFiles `
            'ImageMagick'
    }

    return Join-Path `
        $env:LOCALAPPDATA `
        'NexusTools\ImageMagick'
}

function Install-ImageMagick {

    $Release = Get-LatestImageMagickInstaller
    $InstallRoot = Get-ImageMagickInstallRoot
    $IsAdmin = Test-IsAdministrator

    $Scope = if ($IsAdmin) { 'machine' } else { 'user' }

    Write-EnvironmentLog `
        'INFO' `
        'IMAGEMAGICK' `
        "Latest stable discovered: $($Release.BaseVersion)-$($Release.Build)"

    Write-EnvironmentLog `
        'INFO' `
        'IMAGEMAGICK' `
        "Install scope: $Scope"

    Write-EnvironmentLog `
        'INFO' `
        'IMAGEMAGICK' `
        "Install root: $InstallRoot"

    $Installer = Join-Path `
        $env:TEMP `
        "imagemagick-$ExecutionId.exe"

    try {

        Download-File `
            -Uri $Release.Url `
            -Destination $Installer

        if (!(Test-Path -LiteralPath $Installer)) {
            throw 'IMAGEMAGICK_INSTALLER_DOWNLOAD_FAILED'
        }

        $InstallerInfo = Get-Item `
            -LiteralPath $Installer `
            -ErrorAction Stop

        if ($InstallerInfo.Length -lt 1MB) {
            throw 'IMAGEMAGICK_INSTALLER_INVALID'
        }

        Write-EnvironmentLog `
            'INFO' `
            'IMAGEMAGICK' `
            "Installer downloaded: $([math]::Round($InstallerInfo.Length / 1MB, 2)) MB"

        # Only remove an existing installation that belongs to this
        # worker's managed location. Never touch unrelated installs.
        if (Test-Path -LiteralPath $InstallRoot) {

            Write-EnvironmentLog `
                'INFO' `
                'IMAGEMAGICK' `
                'Removing previous managed ImageMagick installation'

            Remove-Item `
                -LiteralPath $InstallRoot `
                -Recurse `
                -Force `
                -ErrorAction Stop
        }

        New-Item `
            -ItemType Directory `
            -Force `
            -Path $InstallRoot `
            -ErrorAction Stop |
            Out-Null

        $Arguments = @(
            '/VERYSILENT'
            '/SUPPRESSMSGBOXES'
            '/NORESTART'
            '/SP-'
            "/DIR=$InstallRoot"
        )

        Write-EnvironmentLog `
            'INFO' `
            'IMAGEMAGICK' `
            "Installing ImageMagick into $InstallRoot"

        $Process = Start-Process `
            -FilePath $Installer `
            -ArgumentList $Arguments `
            -Wait `
            -PassThru `
            -NoNewWindow

        if ($Process.ExitCode -ne 0) {
            throw "IMAGEMAGICK_INSTALL_FAILED_EXIT_$($Process.ExitCode)"
        }

        $MagickExecutable = Join-Path `
            $InstallRoot `
            'magick.exe'

        if (!(Test-Path -LiteralPath $MagickExecutable)) {
            $PossibleExecutable = Join-Path `
                $InstallRoot `
                'bin\magick.exe'

            if (Test-Path -LiteralPath $PossibleExecutable) {
                $MagickExecutable = $PossibleExecutable
            }
        }

        if (!(Test-Path -LiteralPath $MagickExecutable)) {
            throw 'IMAGEMAGICK_EXECUTABLE_NOT_FOUND'
        }

        Write-EnvironmentLog `
            'INFO' `
            'IMAGEMAGICK' `
            'Verifying ImageMagick'

        $VersionOutput = & $MagickExecutable '-version' 2>&1

        if ($LASTEXITCODE -ne 0) {
            throw 'IMAGEMAGICK_EXECUTION_VERIFICATION_FAILED'
        }

        $VersionText = $VersionOutput | Out-String
        $VersionMatch = [regex]::Match(
            $VersionText,
            'ImageMagick\s+([0-9]+\.[0-9]+\.[0-9]+(?:-[0-9]+)?)',
            [System.Text.RegularExpressions.RegexOptions]::IgnoreCase
        )

        if (!$VersionMatch.Success) {
            throw 'IMAGEMAGICK_VERSION_NOT_READ'
        }

        $InstalledVersion = $VersionMatch.Groups[1].Value

        Write-EnvironmentLog `
            'INFO' `
            'IMAGEMAGICK' `
            "Installed: ImageMagick $InstalledVersion"

        $PathDirectory = Split-Path -Parent $MagickExecutable

        if ($IsAdmin) {
            Add-MachinePath `
                -PathToAdd $PathDirectory
        }
        else {
            Add-UserPath `
                -PathToAdd $PathDirectory
        }

        Refresh-CurrentProcessPath

        Write-EnvironmentLog `
            'INFO' `
            'IMAGEMAGICK' `
            'Installation completed'

        return $MagickExecutable
    }
    finally {

        if (Test-Path -LiteralPath $Installer) {
            Remove-Item `
                -LiteralPath $Installer `
                -Force `
                -ErrorAction SilentlyContinue
        }
    }
}

# ============================================================
# MACHINE PATH
# ============================================================

function Add-MachinePath {
    param(
        [string]$PathToAdd
    )

    if ([string]::IsNullOrWhiteSpace($PathToAdd)) {
        return
    }

    if (!(Test-Path -LiteralPath $PathToAdd)) {
        return
    }

    $Current = [Environment]::GetEnvironmentVariable(
        "Path",
        "Machine"
    )

    $Entries = @(
        $Current -split ";" |
        Where-Object {
            ![string]::IsNullOrWhiteSpace($_)
        }
    )

    $Exists = $Entries |
        Where-Object {
            $_.TrimEnd("\") -ieq $PathToAdd.TrimEnd("\")
        }

    if ($null -eq $Exists) {

        $NewPath = (
            $Entries + $PathToAdd
        ) -join ";"

        [Environment]::SetEnvironmentVariable(
            "Path",
            $NewPath,
            "Machine"
        )

        Write-EnvironmentLog `
            "INFO" `
            "PATH" `
            "Added machine PATH entry: $PathToAdd"
    }
}

function Refresh-CurrentProcessPath {

    $MachinePath =
        [Environment]::GetEnvironmentVariable(
            "Path",
            "Machine"
        )

    $UserPath =
        [Environment]::GetEnvironmentVariable(
            "Path",
            "User"
        )

    if ([string]::IsNullOrWhiteSpace($UserPath)) {
        $env:Path = $MachinePath
    }
    else {
        $env:Path = "$MachinePath;$UserPath"
    }
}

# ============================================================
# PYTHON INSTALL
# ============================================================

function Install-Python {

    $Release = Get-LatestPythonInstaller

    Write-EnvironmentLog `
        "INFO" `
        "PYTHON" `
        "Latest stable discovered: $($Release.Version)"

    $Installer = Join-Path `
        $env:TEMP `
        $Release.FileName

    Download-File `
        -Uri $Release.Url `
        -Destination $Installer

    if (Test-IsAdministrator) {
        $Arguments = @(
            "/quiet",
            "InstallAllUsers=1",
            "PrependPath=1",
            "Include_pip=1",
            "Include_test=0"
        )
    }
    else {
        $PythonUserRoot = Join-Path $env:LOCALAPPDATA "NexusTools\Python"

        $Arguments = @(
            "/quiet",
            "InstallAllUsers=0",
            "TargetDir=$PythonUserRoot",
            "PrependPath=1",
            "Include_pip=1",
            "Include_test=0"
        )
    }

    Write-EnvironmentLog `
        "INFO" `
        "PYTHON" `
        "Installing latest stable Python"

    $Process = Start-Process `
        -FilePath $Installer `
        -ArgumentList $Arguments `
        -Wait `
        -PassThru

    Remove-Item `
        -LiteralPath $Installer `
        -Force `
        -ErrorAction SilentlyContinue

    if ($Process.ExitCode -ne 0) {
        throw "PYTHON_INSTALL_FAILED_EXIT_$($Process.ExitCode)"
    }

    Refresh-CurrentProcessPath
}

# ============================================================
# FFMPEG INSTALL
# ============================================================

function Get-FFmpegInstallRoot {

    if (Test-IsAdministrator) {

        return Join-Path `
            $env:ProgramFiles `
            "FFmpeg"
    }

    return Join-Path `
        $env:LOCALAPPDATA `
        "NexusTools\FFmpeg"
}

function Add-UserPath {

    param(
        [Parameter(Mandatory = $true)]
        [string]$PathToAdd
    )

    $CurrentPath = [Environment]::GetEnvironmentVariable(
        "Path",
        "User"
    )

    $Entries = @()

    if (-not [string]::IsNullOrWhiteSpace($CurrentPath)) {

        $Entries = $CurrentPath -split ";" |
            Where-Object {
                -not [string]::IsNullOrWhiteSpace($_)
            }
    }

    $NormalizedTarget = $PathToAdd.TrimEnd("\").ToLowerInvariant()

    $AlreadyExists = $Entries | Where-Object {

        $_.TrimEnd("\").ToLowerInvariant() -eq $NormalizedTarget

    }

    if ($null -eq $AlreadyExists) {

        $NewPath = (
            @($Entries) + $PathToAdd
        ) -join ";"

        [Environment]::SetEnvironmentVariable(
            "Path",
            $NewPath,
            "User"
        )
    }
}

function Add-FFmpegPath {

    param(
        [Parameter(Mandatory = $true)]
        [string]$PathToAdd
    )

    if (Test-IsAdministrator) {

        Add-MachinePath `
            -PathToAdd $PathToAdd

        return
    }

    Add-UserPath `
        -PathToAdd $PathToAdd
}

function Install-FFmpeg {

    $Archive = Join-Path `
        $env:TEMP `
        "ffmpeg-release-essentials-$ExecutionId.zip"

    $Temp = Join-Path `
        $env:TEMP `
        "ffmpeg-environment-$ExecutionId"

    $InstallRoot = Get-FFmpegInstallRoot

    $FFmpegBin = Join-Path `
        $InstallRoot `
        "bin"

    try {

        Write-EnvironmentLog `
            "INFO" `
            "FFMPEG" `
            "Install scope: $(if (Test-IsAdministrator) { 'machine' } else { 'user' })"

        Write-EnvironmentLog `
            "INFO" `
            "FFMPEG" `
            "Install root: $InstallRoot"

        # ----------------------------------------------------
        # DOWNLOAD
        # ----------------------------------------------------

        Download-File `
            -Uri $FFmpegReleaseUrl `
            -Destination $Archive

        # ----------------------------------------------------
        # CLEAN EXTRACTION DIRECTORY
        # ----------------------------------------------------

        if (Test-Path -LiteralPath $Temp) {

            Remove-Item `
                -LiteralPath $Temp `
                -Recurse `
                -Force `
                -ErrorAction Stop
        }

        New-Item `
            -ItemType Directory `
            -Force `
            -Path $Temp `
            -ErrorAction Stop |
            Out-Null

        Write-EnvironmentLog `
            "INFO" `
            "FFMPEG" `
            "Extracting latest stable FFmpeg"

        # ----------------------------------------------------
        # EXTRACT
        # ----------------------------------------------------

        Expand-Archive `
            -LiteralPath $Archive `
            -DestinationPath $Temp `
            -Force `
            -ErrorAction Stop

        # ----------------------------------------------------
        # LOCATE BINARY
        # ----------------------------------------------------

        $Root = Get-ChildItem `
            -LiteralPath $Temp `
            -Directory `
            -Recurse |
            Where-Object {

                Test-Path `
                    -LiteralPath (
                        Join-Path `
                            $_.FullName `
                            "bin\ffmpeg.exe"
                    )

            } |
            Select-Object -First 1

        if ($null -eq $Root) {

            throw "FFMPEG_BINARY_NOT_FOUND"
        }

        $ExtractedBin = Join-Path `
            $Root.FullName `
            "bin\ffmpeg.exe"

        if (!(Test-Path -LiteralPath $ExtractedBin)) {

            throw "FFMPEG_EXECUTABLE_NOT_FOUND"
        }

        # ----------------------------------------------------
        # INSTALL DIRECTORY
        # ----------------------------------------------------

        if (Test-Path -LiteralPath $InstallRoot) {

            Write-EnvironmentLog `
                "INFO" `
                "FFMPEG" `
                "Removing previous FFmpeg installation"

            Remove-Item `
                -LiteralPath $InstallRoot `
                -Recurse `
                -Force `
                -ErrorAction Stop
        }

        New-Item `
            -ItemType Directory `
            -Force `
            -Path $InstallRoot `
            -ErrorAction Stop |
            Out-Null

        # ----------------------------------------------------
        # COPY
        # ----------------------------------------------------

        Write-EnvironmentLog `
            "INFO" `
            "FFMPEG" `
            "Installing FFmpeg into $InstallRoot"

        Copy-Item `
            -Path (
                Join-Path `
                    $Root.FullName `
                    "*"
            ) `
            -Destination $InstallRoot `
            -Recurse `
            -Force `
            -ErrorAction Stop

        # ----------------------------------------------------
        # VERIFY
        # ----------------------------------------------------

        $InstalledExecutable = Join-Path `
            $InstallRoot `
            "bin\ffmpeg.exe"

        if (!(Test-Path -LiteralPath $InstalledExecutable)) {

            throw "FFMPEG_INSTALL_VERIFICATION_FAILED"
        }

        $VersionOutput = & `
            $InstalledExecutable `
            "-version" `
            2>&1

        if ($LASTEXITCODE -ne 0) {

            throw "FFMPEG_EXECUTION_VERIFICATION_FAILED"
        }

        $VersionLine = $VersionOutput |
            Select-String `
                -Pattern "^ffmpeg version" |
            Select-Object -First 1

        Write-EnvironmentLog `
            "INFO" `
            "FFMPEG" `
            "Installed: $($VersionLine.Line)"

        # ----------------------------------------------------
        # PATH
        # ----------------------------------------------------

        Add-FFmpegPath `
            -PathToAdd $FFmpegBin

        Refresh-CurrentProcessPath

        Write-EnvironmentLog `
            "INFO" `
            "FFMPEG" `
            "Installation completed"

        return $InstalledExecutable
    }
    finally {

        # ----------------------------------------------------
        # CLEANUP
        # ----------------------------------------------------

        if (Test-Path -LiteralPath $Archive) {

            Remove-Item `
                -LiteralPath $Archive `
                -Force `
                -ErrorAction SilentlyContinue
        }

        if (Test-Path -LiteralPath $Temp) {

            Remove-Item `
                -LiteralPath $Temp `
                -Recurse `
                -Force `
                -ErrorAction SilentlyContinue
        }
    }
}

# ============================================================
# MAIN
# ============================================================

try {

    Write-NexusSignal `
        -Status "running" `
        -Progress 5 `
        -Note @{
            operation = "detect"
            message = "Detecting machine capabilities"
        }

    Write-EnvironmentLog `
        "INFO" `
        "START" `
        "Machine environment worker started"

    $Python = Get-PythonCapability
    $FFmpeg = Get-FFmpegCapability
    $ImageMagick = Get-ImageMagickCapability

    $NeedsPython =
        !$Python.available

    $NeedsFFmpeg =
        !$FFmpeg.available

    $NeedsImageMagick =
        !$ImageMagick.available

    Write-EnvironmentLog `
        "INFO" `
        "DETECT" `
        "Python=$($Python.version) FFmpeg=$($FFmpeg.version) ImageMagick=$($ImageMagick.version)"

    Write-NexusSignal `
        -Status "running" `
        -Progress 15 `
        -Note @{
            operation = "detect"
            python = $Python.available
            ffmpeg = $FFmpeg.available
            imagemagick = $ImageMagick.available
        }

    # --------------------------------------------------------
    # Python
    # --------------------------------------------------------

    if ($NeedsPython) {

        Write-NexusSignal `
            -Status "running" `
            -Progress 25 `
            -Note @{
                operation = "python"
                action = "install_latest_stable"
            }

        Install-Python
    }

    # --------------------------------------------------------
    # FFmpeg
    # --------------------------------------------------------

    if ($NeedsFFmpeg) {

        Write-NexusSignal `
            -Status "running" `
            -Progress 45 `
            -Note @{
                operation = "ffmpeg"
                action = "install_latest_stable"
            }

        Install-FFmpeg
    }

    # --------------------------------------------------------
    # ImageMagick
    # --------------------------------------------------------

    if ($NeedsImageMagick) {

        Write-NexusSignal `
            -Status "running" `
            -Progress 65 `
            -Note @{
                operation = "imagemagick"
                action = "install_latest_stable"
            }

        Install-ImageMagick
    }

    # --------------------------------------------------------
    # Refresh + final detection
    # --------------------------------------------------------

    Refresh-CurrentProcessPath

    Write-NexusSignal `
        -Status "running" `
        -Progress 85 `
        -Note @{
            operation = "verify"
            message = "Verifying machine capabilities"
        }

    $Python = Get-PythonCapability
    $FFmpeg = Get-FFmpegCapability
    $ImageMagick = Get-ImageMagickCapability

    $Capabilities = [ordered]@{
        python = @{
            available = $Python.available
            version = $Python.version
            path = $Python.path
            ready = $Python.available
        }

        ffmpeg = @{
            available = $FFmpeg.available
            version = $FFmpeg.version
            path = $FFmpeg.path
            ready = $FFmpeg.available
        }

        imagemagick = @{
            available = $ImageMagick.available
            version = $ImageMagick.version
            path = $ImageMagick.path
            ready = $ImageMagick.available
        }
    }

    $Ready =
        $Capabilities.python.ready -and
        $Capabilities.ffmpeg.ready -and
        $Capabilities.imagemagick.ready

    if (!$Ready) {
        throw "MACHINE_ENVIRONMENT_NOT_READY"
    }

    Write-MachineState `
        -Status "ready" `
        -Capabilities $Capabilities `
        -Sources @{
            python = $PythonWindowsPage
            ffmpeg = $FFmpegReleaseUrl
            imagemagick = $ImageMagickWindowsReleasePage
        }

    Write-EnvironmentLog `
        "INFO" `
        "COMPLETE" `
        "Machine environment READY"

    Write-NexusSignal `
        -Status "completed" `
        -Progress 100 `
        -Note @{
            operation = "complete"
            message = "Machine environment ready"
        } `
        -Result @{
            ready = $true
            capabilities = $Capabilities
        }

    exit 0
}
catch {

    $Message = $_.Exception.Message

    Write-EnvironmentLog `
        "ERROR" `
        "FAILED" `
        $Message

    try {

        $Python = Get-PythonCapability
        $FFmpeg = Get-FFmpegCapability
        $ImageMagick = Get-ImageMagickCapability

        $Capabilities = @{
            python = @{
                available = $Python.available
                version = $Python.version
                path = $Python.path
            }

            ffmpeg = @{
                available = $FFmpeg.available
                version = $FFmpeg.version
                path = $FFmpeg.path
            }

            imagemagick = @{
                available = $ImageMagick.available
                version = $ImageMagick.version
                path = $ImageMagick.path
            }
        }

        Write-MachineState `
            -Status "failed" `
            -Capabilities $Capabilities
    }
    catch {
    }

    Write-NexusSignal `
        -Status "failed" `
        -Progress 100 `
        -Note @{
            operation = "failed"
            error = $Message
        } `
        -Result @{
            ready = $false
            error = $Message
        }

    exit 1
}
