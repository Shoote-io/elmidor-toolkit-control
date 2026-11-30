
# =====================================================================
# KAYA NEXUS PERSONAL OS BOOTSTRAP
# PERSONAL DIGITAL ENVIRONMENT / SAFETY WORKER
# =====================================================================

[CmdletBinding()]
param(
    [string]$CommandFile = '',
    [string]$ExecutionId = ''
)

$ErrorActionPreference = 'Stop'

# =====================================================================
# 1. VERSION / CONTEXT
# =====================================================================

$WorkerVersion = '1.0.0'
$ArchitectureVersion = '1.0.0'

$StartedAt = (Get-Date).ToUniversalTime().ToString('o')

$ContextPath = $env:NEXUS_CONTEXT_PATH

if ([string]::IsNullOrWhiteSpace($ContextPath)) {
    throw 'NEXUS_CONTEXT_PATH_NOT_CONFIGURED'
}

if (!(Test-Path -LiteralPath $ContextPath -PathType Leaf)) {
    throw "NEXUS_CONTEXT_NOT_FOUND: $ContextPath"
}

$Context = Get-Content `
    -LiteralPath $ContextPath `
    -Raw `
    -Encoding UTF8 | ConvertFrom-Json

if (
    $null -eq $Context.PATHS -or
    [string]::IsNullOrWhiteSpace([string]$Context.PATHS.ROOT)
) {
    throw 'NEXUS_CONTEXT_ROOT_NOT_DEFINED'
}

$KayaRoot = [string]$Context.PATHS.ROOT

$PersonalOSRoot = Join-Path `
    $KayaRoot `
    'ENTITY\PROFILE\PERSONAL-OS'

$RuntimeRoot = if (
    $Context.PATHS.RUNTIME -and
    -not [string]::IsNullOrWhiteSpace([string]$Context.PATHS.RUNTIME)
) {
    [string]$Context.PATHS.RUNTIME
}
else {
    Join-Path $KayaRoot 'RUNTIME'
}

$LogRoot = if (
    $Context.PATHS.LOGS -and
    -not [string]::IsNullOrWhiteSpace([string]$Context.PATHS.LOGS)
) {
    [string]$Context.PATHS.LOGS
}
else {
    Join-Path $RuntimeRoot 'LOGS'
}

$SignalRoot = if (
    $Context.PATHS.SIGNALS -and
    -not [string]::IsNullOrWhiteSpace([string]$Context.PATHS.SIGNALS)
) {
    [string]$Context.PATHS.SIGNALS
}
else {
    Join-Path $RuntimeRoot 'BUS\signals'
}

$LogPath = Join-Path `
    $LogRoot `
    'bootstrap.personal-os.log'

$CommandId = ''
$PersonalOSId = ''

# =====================================================================
# 2. LOGGING
# =====================================================================

function Write-WorkerLog {
    param(
        [Parameter(Mandatory = $true)]
        [string]$Level,

        [Parameter(Mandatory = $true)]
        [string]$Message
    )

    $Timestamp = (Get-Date).ToUniversalTime().ToString('o')

    Add-Content `
        -LiteralPath $LogPath `
        -Value "[$Timestamp][$Level][PERSONAL-OS] $Message" `
        -Encoding UTF8
}

# =====================================================================
# 3. COMMAND CONTEXT
# =====================================================================

function Import-CommandContext {

    if ([string]::IsNullOrWhiteSpace($CommandFile)) {
        return
    }

    if (!(Test-Path -LiteralPath $CommandFile -PathType Leaf)) {
        throw "COMMAND_FILE_NOT_FOUND: $CommandFile"
    }

    $Command = Get-Content `
        -LiteralPath $CommandFile `
        -Raw `
        -Encoding UTF8 | ConvertFrom-Json

    if ($Command.command_id) {
        $script:CommandId = [string]$Command.command_id
    }
}

# =====================================================================
# 4. DIRECTORY / JSON SAFETY
# =====================================================================

function Ensure-Directory {
    param(
        [Parameter(Mandatory = $true)]
        [string]$Path
    )

    if (!(Test-Path -LiteralPath $Path -PathType Container)) {

        New-Item `
            -ItemType Directory `
            -Path $Path `
            -Force | Out-Null

        Write-WorkerLog 'INFO' "DIRECTORY_CREATED $Path"
    }
}

function Ensure-JsonFile {
    param(
        [Parameter(Mandatory = $true)]
        [string]$Path,

        [Parameter(Mandatory = $true)]
        [object]$Data
    )

    if (Test-Path -LiteralPath $Path -PathType Leaf) {
        Write-WorkerLog 'INFO' "EXISTING_FILE_PRESERVED $Path"
        return
    }

    $Directory = Split-Path -Parent $Path

    Ensure-Directory -Path $Directory

    $Json = ConvertTo-Json `
        -InputObject $Data `
        -Depth 30

    $TempPath = "$Path.tmp"

    Set-Content `
        -LiteralPath $TempPath `
        -Value $Json `
        -Encoding UTF8

    Move-Item `
        -LiteralPath $TempPath `
        -Destination $Path `
        -Force

    Write-WorkerLog 'INFO' "FILE_CREATED $Path"
}

# =====================================================================
# 5. WORKER SIGNAL
# =====================================================================

function Write-WorkerSignal {
    param(
        [string]$Status,
        [int]$Progress,
        [string]$Note,
        [object]$Result = $null
    )

    if ([string]::IsNullOrWhiteSpace($ExecutionId)) {
        return
    }

    $Signal = [ordered]@{
        command_id = $CommandId
        execution_id = $ExecutionId
        phase = 'worker'
        engine = 'personal-os'
        status = $Status
        progress = $Progress
        note = $Note
        result = $Result
        timestamp = (Get-Date).ToUniversalTime().ToString('o')
    }

    $SignalPath = Join-Path `
        $SignalRoot `
        "$ExecutionId.worker.json"

    $TempPath = "$SignalPath.tmp"

    $Json = ConvertTo-Json `
        -InputObject $Signal `
        -Depth 30

    Set-Content `
        -LiteralPath $TempPath `
        -Value $Json `
        -Encoding UTF8

    Move-Item `
        -LiteralPath $TempPath `
        -Destination $SignalPath `
        -Force
}

# =====================================================================
# 6. PERSONAL OS DIRECTORY MAP
# =====================================================================

function Initialize-DirectoryStructure {

    $Directories = @(

        # Personal OS domains
        'SYSTEM'
        'DATA'
        'LIFE'
        'SERVICES'
        'LOGS'
        'CONNECTIONS'
        'TOOLS'
        'WORKSPACES'
        'STATE'

        # life domains
        'LIFE\activity'

        # Connection domains
        'CONNECTIONS\accounts'
        'CONNECTIONS\services'
        'CONNECTIONS\integrations'

        # services domains
        'SERVICES\notes'
        'SERVICES\documents'

        # workspaces domains
        'WORKSPACES\work'
        'WORKSPACES\personal'

        # state domains
        'STATE\archive'
        'STATE\inbox'

        # tools domains
        'TOOLS\downloads'
        'TOOLS\projects'

        # data domains
        'DATA\prompts'
        'DATA\library'

    )

    foreach ($RelativePath in $Directories) {

        $FullPath = Join-Path `
            $PersonalOSRoot `
            $RelativePath

        Ensure-Directory -Path $FullPath
    }
}

# =====================================================================
# 7. CORE INITIALIZATION
# =====================================================================

function Initialize-Core {

    $IdentityPath = Join-Path $PersonalOSRoot 'SYSTEM\identity.json'

    $PersonalOSId = [guid]::NewGuid().ToString()

    if (Test-Path -LiteralPath $IdentityPath -PathType Leaf) {

        try {
            $ExistingIdentity = Get-Content `
                -LiteralPath $IdentityPath `
                -Raw `
                -Encoding UTF8 | ConvertFrom-Json

            if ($ExistingIdentity.personal_os_id) {
                $PersonalOSId = [string]$ExistingIdentity.personal_os_id
            }
        }
        catch {
            throw "IDENTITY_FILE_INVALID: $IdentityPath"
        }
    }

    $script:PersonalOSId = $PersonalOSId

    $Identity = [ordered]@{
        schema_version = '1.0.0'
        personal_os_id = $PersonalOSId
        entity_type = 'digital-human-environment'
        status = 'initialized'
        created_at = $StartedAt
    }

    $Manifest = [ordered]@{
        schema_version = '1.0.0'
        name = 'Personal OS'
        architecture_version = $ArchitectureVersion
        worker_version = $WorkerVersion
        parent_system = 'Elmidor Nexus'
        entity_root = $PersonalOSRoot

        domains = @(
            'SYSTEM'
            'DATA'
            'LIFE'
            'SERVICES'
            'LOGS'
            'CONNECTIONS'
            'TOOLS'
            'WORKSPACES'
            'STATE'
        )

        capabilities = @(
            'general'
            'identity'
            'accounts'
            'personal-organization'
            'knowledge-management'
            'activity-management'
        )

        created_at = $StartedAt
    }

    $Configuration = [ordered]@{
        schema_version = '1.0.0'
        language = $null
        timezone = $null
        date_format = 'yyyy-MM-dd'
        time_format = '24h'
        default_space = 'personal'
        automatic_archival = $false
        created_at = $StartedAt
    }

    $Permissions = [ordered]@{
        schema_version = '1.0.0'
        default_access = 'restricted'
        external_connections = $false
        account_access = $false
        credential_access = $false
        filesystem_access = 'personal-os-root'
        require_authorization_for_sensitive_actions = $true
    }

    $Policies = [ordered]@{
        schema_version = '1.0.0'
        preserve_existing_data = $true
        create_optional_resources_on_demand = $true
        prevent_duplicate_records = $true
        protect_credentials = $true
        require_authorization_for_external_actions = $true
    }

    Ensure-JsonFile `
        -Path $IdentityPath `
        -Data $Identity

    Ensure-JsonFile `
        -Path (Join-Path $PersonalOSRoot 'SYSTEM\manifest.json') `
        -Data $Manifest

    Ensure-JsonFile `
        -Path (Join-Path $PersonalOSRoot 'SYSTEM\configuration.json') `
        -Data $Configuration

    Ensure-JsonFile `
        -Path (Join-Path $PersonalOSRoot 'SYSTEM\permissions.json') `
        -Data $Permissions

    Ensure-JsonFile `
        -Path (Join-Path $PersonalOSRoot 'SYSTEM\policies.json') `
        -Data $Policies
}

# =====================================================================
# 8. LIFE INITIALIZATION
# =====================================================================

function Initialize-Life {

    $Profile = [ordered]@{
        schema_version = '2.0.0'
        profile_id = [guid]::NewGuid().ToString()
        display_name = $null
        description = $null
        profile_type = @(
            'general'
        )
        created_at = $StartedAt
    }

    $Preferences = [ordered]@{
        schema_version = '2.0.0'
        communication = @{}
        organization = @{}
        productivity = @{}
        accessibility = @{}
        updated_at = $StartedAt
    }

    Ensure-JsonFile `
        -Path (Join-Path $PersonalOSRoot 'LIFE\profile.json') `
        -Data $Profile

    Ensure-JsonFile `
        -Path (Join-Path $PersonalOSRoot 'LIFE\preferences.json') `
        -Data $Preferences

}

# =====================================================================
# 9. ACCOUNTS INITIALIZATION
# =====================================================================

function Initialize-Accounts {

    $AccountRecordTemplate = [ordered]@{
        account_id = $null
        account_type = $null
        category = $null
        provider = $null
        service = $null
        platform = $null

        display_name = $null
        username = $null
        email = $null
        profile_url = $null

        status = $null
        role = $null
        roles = @()

        identifiers = @{}
        tags = @()
        metadata = @{}

        connection_ref = $null
        credential_ref = $null

        notes = $null

        created_at = $null
        updated_at = $null
        last_verified_at = $null
    }

    $Registry = [ordered]@{
        schema_version = '2.0.0'
        registry_type = 'digital-account-registry'

        purpose = 'Generic registry for any digital account or identity.'
        secrets_policy = 'Store references only. Never store plaintext credentials or secrets.'

        accounts = @()
        total_accounts = 0

        supported_categories = @(
            'identity'
            'communication'
            'social'
            'work'
            'business'
            'finance'
            'shopping'
            'education'
            'cloud'
            'developer'
            'media'
            'gaming'
            'community'
            'productivity'
            'other'
        )

        record_template = $AccountRecordTemplate

        created_at = $StartedAt
        updated_at = $StartedAt
    }

    Ensure-JsonFile `
        -Path (
            Join-Path `
                $PersonalOSRoot `
                'CONNECTIONS\accounts\registry.json'
        ) `
        -Data $Registry
}

# =====================================================================
# 10. STATE INITIALIZATION
# =====================================================================

function Initialize-State {

    $BootstrapState = [ordered]@{
        schema_version = '1.0.0'
        personal_os_id = $PersonalOSId
        architecture_version = $ArchitectureVersion
        worker_version = $WorkerVersion
        bootstrap_status = 'completed'
        last_bootstrap_at = $StartedAt
        parent_runtime = 'Elmidor Nexus'
    }

    $StatePath = Join-Path `
        $PersonalOSRoot `
        'STATE\bootstrap.state.json'

    Ensure-JsonFile `
        -Path $StatePath `
        -Data $BootstrapState
}

# =====================================================================
# 11. MAIN EXECUTION
# =====================================================================

$ExitCode = 0

$Result = $null

try {

    Ensure-Directory -Path $LogRoot
    Ensure-Directory -Path $SignalRoot

    Write-WorkerLog 'INFO' "WORKER_START version=$WorkerVersion"
    Write-WorkerLog 'INFO' "KAYA_ROOT=$KayaRoot"
    Write-WorkerLog 'INFO' "PERSONAL_OS_ROOT=$PersonalOSRoot"

    Write-WorkerSignal `
        -Status 'running' `
        -Progress 5 `
        -Note 'Loading Personal OS context.'

    Import-CommandContext

    if (!(Test-Path -LiteralPath $KayaRoot -PathType Container)) {
        throw "KAYA_ROOT_NOT_FOUND: $KayaRoot"
    }

    Ensure-Directory -Path $PersonalOSRoot

    Write-WorkerSignal `
        -Status 'running' `
        -Progress 20 `
        -Note 'Initializing Personal OS domains.'

    Initialize-DirectoryStructure

    Write-WorkerSignal `
        -Status 'running' `
        -Progress 45 `
        -Note 'Initializing Core architecture.'

    Initialize-Core

    Write-WorkerSignal `
        -Status 'running' `
        -Progress 65 `
        -Note 'Initializing personal environment.'

    Initialize-Life

    Write-WorkerSignal `
        -Status 'running' `
        -Progress 80 `
        -Note 'Initializing digital account registry.'

    Initialize-Accounts

    Initialize-State

    $Result = [ordered]@{
        command_id = $CommandId
        execution_id = $ExecutionId
        personal_os_id = $PersonalOSId
        personal_os_root = $PersonalOSRoot
        architecture_version = $ArchitectureVersion
        worker_version = $WorkerVersion
        status = 'completed'
        initialized_domains = @(
            'SYSTEM'
            'DATA'
            'LIFE'
            'SERVICES'
            'LOGS'
            'CONNECTIONS'
            'TOOLS'
            'WORKSPACES'
            'STATE'
        )
        account_registry = Join-Path `
            $PersonalOSRoot `
            'CONNECTIONS\accounts\registry.json'
        log_path = $LogPath
    }

    Write-WorkerLog 'INFO' 'PERSONAL_OS_INITIALIZATION_COMPLETED'

    Write-WorkerSignal `
        -Status 'completed' `
        -Progress 100 `
        -Note 'Personal OS initialized successfully.' `
        -Result $Result

}
catch {

    $ExitCode = 1

    $ErrorMessage = $_.Exception.Message

    $Result = [ordered]@{
        command_id = $CommandId
        execution_id = $ExecutionId
        personal_os_id = $PersonalOSId
        personal_os_root = $PersonalOSRoot
        status = 'failed'
        error = $ErrorMessage
        log_path = $LogPath
    }

    try {

        Write-WorkerLog 'ERROR' $ErrorMessage

        Write-WorkerSignal `
            -Status 'failed' `
            -Progress 100 `
            -Note $ErrorMessage `
            -Result $Result

    }
    catch {
        Write-Error "WORKER_FAILURE_SIGNAL_ERROR: $($_.Exception.Message)"
    }
}

# =====================================================================
# 14. FINAL OUTPUT
# =====================================================================

if ($null -ne $Result) {

    $Result | ConvertTo-Json -Depth 20
}

exit $ExitCode
