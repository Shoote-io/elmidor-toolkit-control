
# =========================================================
# ELMIDOR NEXUS â€” LISTENER ENGINE
# DISTRIBUTED COMMAND INGESTION + STATE SYNCHRONIZATION
# STABLE / SAFE / NORMALIZED VERSION
# =========================================================

param()

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
$Utf8NoBom = New-Object System.Text.UTF8Encoding($false)
$ScriptVersion = '1.0.0'
$ScriptName    = 'listener.engine'

# =========================================================
# CONTEXT
# =========================================================

$ContextPath =
    $env:NEXUS_CONTEXT_PATH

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

$SupabaseUrl =
    $Context.CLOUD.URL.TrimEnd("/")

$SupabaseKey =
    $Context.CLOUD.KEY

$MachineId =
    $Context.IDENTITY.MACHINE_ID.
        Trim().
        ToLower()

# =========================================================
# PATHS
# =========================================================

$BusRoot =
    Join-Path $Root "RUNTIME\BUS"

$StateRoot =
    Join-Path $Root "RUNTIME\STATE"

$LogRoot =
    Join-Path $Root "RUNTIME\LOGS"

$Incoming =
    Join-Path $BusRoot "incoming"

$Ingress =
    Join-Path $BusRoot "ingress"

$Signals =
    Join-Path $StateRoot "signals"

$Archive =
    Join-Path $StateRoot "archive"

$Failed =
    Join-Path $StateRoot "failed"

$Locks =
    Join-Path $StateRoot "locks"

$Deadletter =
    Join-Path $StateRoot "deadletter"

$ResponseOutput =
    Join-Path $Root "SYSTEM\RESPONSE\output"

$LogFile =
    Join-Path $LogRoot "listener.log"

@(
    $Incoming,
    $Ingress,
    $Signals,
    $Archive,
    $Failed,
    $Locks,
    $Deadletter,
    $ResponseOutput,
    $LogRoot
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
        "Global\ELMIDOR_NEXUS_LISTENER"
    )

if (-not $Mutex.WaitOne(0)) {
    throw "LISTENER_ALREADY_RUNNING"
}

# =========================================================
# HEADERS
# =========================================================

$Headers = @{
    apikey         = $SupabaseKey
    Authorization  = "Bearer $SupabaseKey"
    "Content-Type" = "application/json"
    Prefer         = "return=minimal"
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
        "[LISTENER]" +
        "[$Operation] $Message"

    Write-Host $line

    Add-Content `
        -Path $LogFile `
        -Value $line
}

# =========================================================
# ERROR LOGGING
# =========================================================

function Log-Error {

    param(
        [string]$Operation,
        [string]$Stage,
        [string]$Reason,
        [string]$Context = ""
    )

    $parts = @()

    if (-not [string]::IsNullOrWhiteSpace($Stage)) {
        $parts += "Stage=$Stage"
    }

    if (-not [string]::IsNullOrWhiteSpace($Context)) {
        $parts += $Context
    }

    if ([string]::IsNullOrWhiteSpace($Reason)) {
        $Reason = "Unknown error."
    }

    $parts += "Reason=$Reason"

    Log `
        "ERROR" `
        $Operation `
        ($parts -join "; ")
}

# =========================================================
# TIME
# =========================================================

function Get-UtcTimestamp {

    return (
        [DateTimeOffset]::UtcNow.
            ToString("o")
    )
}

# =========================================================
# LOCKS
# =========================================================

function Get-LockPath {

    param(
        [string]$CommandId
    )

    return (
        Join-Path `
            $Locks `
            "$CommandId.lock"
    )
}

function Has-Lock {

    param(
        [string]$CommandId
    )

    return (
        Test-Path (
            Get-LockPath `
                $CommandId
        )
    )
}

function Create-Lock {

    param(
        [string]$CommandId
    )

    $path =
        Get-LockPath `
            $CommandId

    if (Test-Path $path) {
        return $false
    }

    New-Item `
        -ItemType File `
        -Path $path `
        -Force | Out-Null

    return $true
}

function Release-Lock {

    param(
        [string]$CommandId
    )

    $path =
        Get-LockPath `
            $CommandId

    if (Test-Path $path) {

        Remove-Item `
            $path `
            -Force `
            -ErrorAction SilentlyContinue
    }
}

# =========================================================
# SANITIZE
# =========================================================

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
# CLEAN OBJECT
# =========================================================

function Remove-NullValues {

    param(
        [object]$InputObject,
        [int]$Depth = 0
    )

    # =====================================
    # PREVENT STACK OVERFLOW
    # =====================================

    if ($Depth -gt 12) {
        return $null
    }

    if ($null -eq $InputObject) {
        return $null
    }

    # =====================================
    # STRING
    # =====================================

    if ($InputObject -is [string]) {

        return (
            Sanitize-Text `
                $InputObject
        )
    }

    # =====================================
    # SIMPLE TYPES
    # =====================================

    if (
        $InputObject -is [int] `
        -or
        $InputObject -is [long] `
        -or
        $InputObject -is [double] `
        -or
        $InputObject -is [decimal] `
        -or
        $InputObject -is [bool] `
        -or
        $InputObject -is [datetime]
    ) {

        return $InputObject
    }

    # =====================================
    # ARRAY
    # =====================================

    if (
        $InputObject -is [System.Collections.IEnumerable] `
        -and
        $InputObject -isnot [string] `
        -and
        $InputObject -isnot [hashtable]
    ) {

        $array = @()

        foreach ($item in $InputObject) {

            $clean =
                Remove-NullValues `
                    -InputObject $item `
                    -Depth ($Depth + 1)

            if ($null -ne $clean) {
                $array += $clean
            }
        }

        return $array
    }

    # =====================================
    # OBJECT / HASHTABLE
    # =====================================

    $result = @{}

    $properties =
        if ($InputObject -is [hashtable]) {

            $InputObject.Keys
        }
        else {

            $InputObject.PSObject.Properties.Name
        }

    foreach ($property in $properties) {

        if (
            [string]::IsNullOrWhiteSpace(
                $property
            )
        ) {
            continue
        }

        if ($property -eq "Count") {
            continue
        }

        $value =
            if ($InputObject -is [hashtable]) {

                $InputObject[$property]
            }
            else {

                $InputObject.$property
            }

        if ($null -eq $value) {
            continue
        }

        $clean =
            Remove-NullValues `
                -InputObject $value `
                -Depth ($Depth + 1)

        if ($null -ne $clean) {

            $result[
                $property
            ] = $clean
        }
    }

    return $result
}


# =========================================================
# REMOTE PATCH
# =========================================================

function Update-RemoteCommand {

    param(
        [Parameter(Mandatory = $true)]
        [string]$CommandId,

        [Parameter(Mandatory = $true)]
        [object]$Updates
    )

    $stage = "VALIDATION"

    $json = $null
    $payload = $null
    $response = $null
    $statusCode = $null
    $responseBody = ""

    try {

        # -------------------------------------------------
        # 1. VALIDATE INPUT
        # -------------------------------------------------

        if ([string]::IsNullOrWhiteSpace($CommandId)) {
            throw "CommandId is missing."
        }

        if ($null -eq $Updates) {
            throw "Updates object is null."
        }

        if (
            $Updates -isnot [System.Collections.IDictionary] -and
            $Updates -isnot [PSCustomObject]
        ) {
            throw "Updates must be a Hashtable, Dictionary or PSCustomObject."
        }

        if (
            [string]::IsNullOrWhiteSpace($SupabaseUrl) -or
            [string]::IsNullOrWhiteSpace($SupabaseKey)
        ) {
            throw "Supabase URL or API key is missing."
        }

        if ($null -eq $Headers) {
            throw "HTTP headers are not initialized."
        }

        # -------------------------------------------------
        # 2. NORMALIZE
        # -------------------------------------------------

        $stage = "NORMALIZE"

        $normalized = @{}

        if ($Updates -is [System.Collections.IDictionary]) {

            foreach ($key in $Updates.Keys) {
                $normalized[$key] = $Updates[$key]
            }

        }
        else {

            foreach ($property in $Updates.PSObject.Properties) {
                $normalized[$property.Name] = $property.Value
            }

        }

        $normalized["updated_at"] = Get-UtcTimestamp

        # -------------------------------------------------
        # 3. BUILD PAYLOAD
        # -------------------------------------------------

        $stage = "BUILD_PAYLOAD"

        $payload = Remove-NullValues $normalized

        if ($null -eq $payload) {
            throw "Payload is null after Remove-NullValues."
        }

        if ($payload -is [System.Collections.IDictionary]) {
            $payloadKeys = @($payload.Keys)
        }
        else {
            $payloadKeys = @($payload.PSObject.Properties.Name)
        }

        if ($payloadKeys.Count -eq 0) {
            throw "Payload contains no fields after normalization."
        }

        # -------------------------------------------------
        # 4. SERIALIZE
        # -------------------------------------------------

        $stage = "SERIALIZE"

        $json = ConvertTo-Json `
            -InputObject $payload `
            -Depth 100 `
            -Compress `
            -ErrorAction Stop

        if ([string]::IsNullOrWhiteSpace($json)) {
            throw "ConvertTo-Json returned an empty body."
        }

        # -------------------------------------------------
        # 5. VALIDATE JSON LOCALLY
        # -------------------------------------------------

        $stage = "JSON_VALIDATION"

        $parsedJson = ConvertFrom-Json `
            -InputObject $json `
            -ErrorAction Stop

        if ($null -eq $parsedJson) {
            throw "Serialized JSON resolved to null."
        }

        if ($parsedJson -is [array]) {
            throw "PATCH body must be a JSON object, not an array."
        }

        # -------------------------------------------------
        # 6. PREPARE UTF-8 BODY
        # -------------------------------------------------

        $stage = "ENCODING"

        $Utf8 = New-Object System.Text.UTF8Encoding($false)

        $BodyBytes = $Utf8.GetBytes($json)

        if ($BodyBytes.Length -eq 0) {
            throw "UTF-8 request body is empty."
        }

        # -------------------------------------------------
        # 7. GENERATE PAYLOAD FINGERPRINT
        # -------------------------------------------------

        $stage = "FINGERPRINT"

        $Sha256 = [System.Security.Cryptography.SHA256]::Create()

        try {

            $HashBytes = $Sha256.ComputeHash($BodyBytes)

            $PayloadHash = [BitConverter]::ToString(
                $HashBytes
            ).Replace("-", "").ToLowerInvariant()

        }
        finally {
            $Sha256.Dispose()
        }

        # -------------------------------------------------
        # 8. PREPARE REQUEST
        # -------------------------------------------------

        $stage = "REQUEST_PREPARATION"

        $safeCommandId = [uri]::EscapeDataString(
            $CommandId.Trim()
        )

        $baseUrl = $SupabaseUrl.TrimEnd("/")

        $url = "$baseUrl/rest/v1/commands?command_id=eq.$safeCommandId"

        # Copy headers but let -ContentType define Content-Type.
        $PatchHeaders = @{}

        foreach ($headerName in $Headers.Keys) {

            if (
                $headerName -ine "Content-Type"
            ) {
                $PatchHeaders[$headerName] = $Headers[$headerName]
            }

        }

        # Ensure authentication headers exist.
        if (-not $PatchHeaders.ContainsKey("apikey")) {
            $PatchHeaders["apikey"] = $SupabaseKey
        }

        if (-not $PatchHeaders.ContainsKey("Authorization")) {
            $PatchHeaders["Authorization"] = "Bearer $SupabaseKey"
        }

        # -------------------------------------------------
        # 9. REQUEST DIAGNOSTICS
        # -------------------------------------------------

        $stage = "REQUEST"

        Log `
            "INFO" `
            "REMOTE_PATCH_REQUEST" `
            (
                "CommandId=$CommandId; " +
                "JsonLength=$($json.Length); " +
                "JsonBytes=$($BodyBytes.Length); " +
                "ContentType=application/json; charset=utf-8; "
            )

        # -------------------------------------------------
        # 10. EXECUTE PATCH
        # -------------------------------------------------

        $response = Invoke-WebRequest `
            -Uri $url `
            -Headers $PatchHeaders `
            -Method PATCH `
            -ContentType "application/json; charset=utf-8" `
            -Body $BodyBytes `
            -ErrorAction Stop

        $statusCode = [int]$response.StatusCode

        # -------------------------------------------------
        # 11. CONFIRM HTTP RESULT
        # -------------------------------------------------

        if (
            $statusCode -lt 200 -or
            $statusCode -ge 300
        ) {
            throw "Unexpected HTTP status: $statusCode"
        }

        Log `
            "INFO" `
            "REMOTE_PATCH_CONFIRMED" `
            "HTTP=$statusCode; PayloadHash=$PayloadHash"

        return $true

    }
    catch {

        # -------------------------------------------------
        # 12. CAPTURE ORIGINAL ERROR
        # -------------------------------------------------

        $errorRecord = $_

        $message = $errorRecord.Exception.Message

        if ([string]::IsNullOrWhiteSpace($message)) {
            $message = $errorRecord.ToString()
        }

        # -------------------------------------------------
        # 13. CAPTURE HTTP STATUS AND RESPONSE BODY
        # -------------------------------------------------

        try {

            $httpResponse = $errorRecord.Exception.Response

            if ($null -ne $httpResponse) {

                try {
                    $statusCode = [int]$httpResponse.StatusCode
                }
                catch {
                    $statusCode = $null
                }

                try {

                    if ($httpResponse -is [System.Net.HttpWebResponse]) {

                        $stream = $httpResponse.GetResponseStream()

                        if ($null -ne $stream) {

                            $reader = New-Object System.IO.StreamReader($stream)

                            try {
                                $responseBody = $reader.ReadToEnd()
                            }
                            finally {
                                $reader.Dispose()
                            }

                        }

                    }
                    elseif ($httpResponse.Content) {

                        $responseBody = $httpResponse.Content.ReadAsStringAsync().GetAwaiter().GetResult()

                    }

                }
                catch {
                    $responseBody = ""
                }

            }

        }
        catch {
            $responseBody = ""
        }

        # ErrorDetails may contain the PostgREST response body.
        if (
            [string]::IsNullOrWhiteSpace($responseBody) -and
            $errorRecord.ErrorDetails -and
            $errorRecord.ErrorDetails.Message
        ) {
            $responseBody = $errorRecord.ErrorDetails.Message
        }

        # -------------------------------------------------
        # 14. BUILD DIAGNOSTIC REASON
        # -------------------------------------------------

        $message = Sanitize-Text $message

        $responseBody = Sanitize-Text $responseBody

        $reason = $message

        if (-not [string]::IsNullOrWhiteSpace($responseBody)) {
            $reason = "$message | Response=$responseBody"
        }

        $statusInfo = "HTTP=UNKNOWN"

        if ($null -ne $statusCode) {
            $statusInfo = "HTTP=$statusCode"
        }

        $hashInfo = "PayloadHash=UNAVAILABLE"

        if (-not [string]::IsNullOrWhiteSpace($PayloadHash)) {
            $hashInfo = "PayloadHash=$PayloadHash"
        }

        $sizeInfo = "JsonBytes=UNAVAILABLE"

        if ($null -ne $BodyBytes) {
            $sizeInfo = "JsonBytes=$($BodyBytes.Length)"
        }

        # -------------------------------------------------
        # 15. ONE ERROR RECORD
        # -------------------------------------------------

        Log-Error `
            "REMOTE_PATCH_FAIL" `
            $stage `
            $reason `
            (
                "CommandId=$CommandId; " +
                "$statusInfo; " +
                "$sizeInfo; " +
                "$hashInfo"
            )

Move-Item `
    -LiteralPath $file.FullName `
    -Destination (Join-Path $Deadletter $file.Name) `
    -Force

Log "DEBUG" "FAILED_PATCH_MOVE_TO_REQUIS" "$($file.Name) => $json"
        return $false

    }
}

# =========================================================
# RESPONSE OUTPUT -> SUPABASE RUNTIME EVENTS
# One JSON file = one message candidate
# =========================================================

function Process-ResponseOutput {

    if (-not (Test-Path -LiteralPath $ResponseOutput -PathType Container)) {
        Log-Error ` "FEEDBACK_CONFIG" "ResponseOutput directory is missing."
        return
    }

    $utf8 = New-Object System.Text.UTF8Encoding($false)
    $baseUrl = $SupabaseUrl.TrimEnd("/")
    $tableUrl = "$baseUrl/rest/v1/runtime_events"

    $requestHeaders = @{}

    foreach ($headerName in $Headers.Keys) {
        $requestHeaders[$headerName] = $Headers[$headerName]
    }

    $requestHeaders["Prefer"] = "return=minimal"

    $files = @(
        Get-ChildItem `
            -LiteralPath $ResponseOutput `
            -Filter "*.json" `
            -File `
            -ErrorAction SilentlyContinue |
        Sort-Object LastWriteTimeUtc, Name
    )

    foreach ($file in $files) {

        $messageId = ""
        $tempPath = $null

        try {

            # -------------------------------------------------
            # 1. READ AND VALIDATE MESSAGE
            # -------------------------------------------------

            $message = Get-Content `
                -LiteralPath $file.FullName `
                -Raw `
                -Encoding UTF8 `
                -ErrorAction Stop |
                ConvertFrom-Json -ErrorAction Stop

            $messageId = [string]$message.message_id

            if ([string]::IsNullOrWhiteSpace($messageId)) {
                throw "VALIDATION: message_id is missing."
            }


# -------------------------------------------------
# 2. CHECK LOCAL SYNC STATE
# -------------------------------------------------

$syncState = $null

$syncProperty = $message.PSObject.Properties["database_sync"]

if ($null -ne $syncProperty) {
    $syncState = $syncProperty.Value
}

if ($null -ne $syncState) {

    $syncStatus = [string]$syncState.status
    $syncVerified = [bool]$syncState.verified

    if (
        $syncStatus -eq "STORED" -and
        $syncVerified -eq $true
    ) {

        continue
    }
}


            # -------------------------------------------------
            # 3. VALIDATE REQUIRED FIELDS
            # -------------------------------------------------

            $messageText = [string]$message.content.text
            $language = [string]$message.content.language
            $channel = [string]$message.delivery.channel
            $actionId = [string]$message.action_id

$schemaVersion = [string]$message.schema_version
$candidateType = [string]$message.candidate_type
$urgency       = [string]$message.urgency
$fingerprint   = [string]$message.content_fingerprint

if ([string]::IsNullOrWhiteSpace($schemaVersion)) {
    throw "VALIDATION: schema_version is missing."
}

if ([string]::IsNullOrWhiteSpace($candidateType)) {
    throw "VALIDATION: candidate_type is missing."
}

if ([string]::IsNullOrWhiteSpace($urgency)) {
    throw "VALIDATION: urgency is missing."
}

if ([string]::IsNullOrWhiteSpace($fingerprint)) {
    throw "VALIDATION: content_fingerprint is missing."
}

            if ([string]::IsNullOrWhiteSpace($messageText)) {
                throw "VALIDATION: content.text is missing."
            }

            if ([string]::IsNullOrWhiteSpace($language)) {
                throw "VALIDATION: content.language is missing."
            }

            if ([string]::IsNullOrWhiteSpace($channel)) {
                throw "VALIDATION: delivery.channel is missing."
            }

            if ([string]::IsNullOrWhiteSpace($MachineId)) {
                throw "CONFIG: MachineId is missing."
            }

            if ([string]::IsNullOrWhiteSpace($SupabaseUrl)) {
                throw "CONFIG: SupabaseUrl is missing."
            }

            if (
                $null -eq $Headers -or
                [string]::IsNullOrWhiteSpace([string]$Headers["apikey"]) -or
                [string]::IsNullOrWhiteSpace([string]$Headers["Authorization"])
            ) {
                throw "CONFIG: Supabase authentication headers are missing."
            }

            # -------------------------------------------------
            # 4. BUILD DATABASE RECORD
            # -------------------------------------------------

            $payload = [ordered]@{
                schema_version      = $schemaVersion
                content_fingerprint = $fingerprint
                candidate_type      = $candidateType
                urgency             = $urgency
                context             = $message.context
                provenance          = $message.provenance
                generated_by        = $message.generated_by
            }

            $record = [ordered]@{
                message_id       = $messageId
                action_id        = $actionId
                machine_id       = [string]$MachineId
                record_type      = [string]$message.record_type
                outcome          = [string]$message.outcome
                status           = [string]$message.status
                language         = $language
                message_text     = $messageText
                delivery_channel = $channel
                authorized       = [bool]$message.delivery.authorized
                sent             = [bool]$message.delivery.sent
                payload          = $payload
            }

            if ($message.created_at) {
                $record.created_at = [string]$message.created_at
            }

            if ($message.delivery.sent_at) {
                $record.sent_at = [string]$message.delivery.sent_at
            }

            $json = $record |
                ConvertTo-Json -Depth 50 -Compress

            $bodyBytes = $utf8.GetBytes($json)

            # -------------------------------------------------
            # 5. PREPARE DATABASE LOOKUP
            # -------------------------------------------------

            $encodedMessageId = [System.Uri]::EscapeDataString($messageId)

            $verifyUrl = (
                "$tableUrl" +
                "?message_id=eq.$encodedMessageId" +
                "&select=message_id,machine_id,action_id,payload"
            )

            # -------------------------------------------------
            # 6. CHECK EXISTING RECORD
            # -------------------------------------------------

            $existing = Invoke-RestMethod `
                -Uri $verifyUrl `
                -Headers $requestHeaders `
                -Method GET `
                -ErrorAction Stop

            $existingRecords = @($existing)

            if ($existingRecords.Count -eq 0) {

                # ---------------------------------------------
                # INSERT
                # ---------------------------------------------

                $null = Invoke-RestMethod `
                    -Uri $tableUrl `
                    -Headers $requestHeaders `
                    -Method POST `
                    -Body $bodyBytes `
                    -ContentType "application/json; charset=utf-8" `
                    -ErrorAction Stop

            }
            else {

                # ---------------------------------------------
                # RECONCILE EXISTING RECORD
                # ---------------------------------------------

                $existingRecord = $existingRecords[0]

                if (
                    [string]$existingRecord.machine_id -ne
                    [string]$MachineId
                ) {
                    throw "CONFLICT: MachineId mismatch."
                }

                if (
                    [string]$existingRecord.action_id -ne
                    $actionId
                ) {
                    throw "CONFLICT: ActionId mismatch."
                }

                # Fingerprint is stored inside payload.
                $existingFingerprint = [string](
                    $existingRecord.payload.content_fingerprint
                )

                if ([string]::IsNullOrWhiteSpace($existingFingerprint)) {
                    throw "CONFLICT: Existing record has no payload fingerprint."
                }

                if ($existingFingerprint -ne $fingerprint) {
                    throw (
                        "CONFLICT: Fingerprint mismatch. " +
                        "MessageId=$messageId; " +
                        "Existing=$existingFingerprint; " +
                        "Incoming=$fingerprint"
                    )
                }

                Log "INFO" "FEEDBACK_DATABASE_ALREADY_EXISTS" (
                    "MessageId=$messageId; Fingerprint=$fingerprint"
                )
            }

            # -------------------------------------------------
            # 7. VERIFY DATABASE RECORD
            # -------------------------------------------------

            $verified = Invoke-RestMethod `
                -Uri $verifyUrl `
                -Headers $requestHeaders `
                -Method GET `
                -ErrorAction Stop

            $verifiedRecords = @($verified)

            if ($verifiedRecords.Count -ne 1) {
                throw "DATABASE: Expected exactly one verified record."
            }

            $verifiedRecord = $verifiedRecords[0]

            if (
                [string]$verifiedRecord.message_id -ne $messageId -or
                [string]$verifiedRecord.machine_id -ne [string]$MachineId -or
                [string]$verifiedRecord.action_id -ne $actionId
            ) {
                throw "DATABASE: Record identity verification failed."
            }

            $verifiedFingerprint = [string](
                $verifiedRecord.payload.content_fingerprint
            )

            if (
                [string]::IsNullOrWhiteSpace($verifiedFingerprint) -or
                $verifiedFingerprint -ne $fingerprint
            ) {
                throw "DATABASE: Fingerprint verification failed."
            }

            Log "INFO" "FEEDBACK_DATABASE_CONFIRMED" (
                "MessageId=$messageId; Fingerprint=$verifiedFingerprint"
            )

            # -------------------------------------------------
            # 8. COMMIT LOCAL SYNC STATE
            # -------------------------------------------------

            $message | Add-Member `
                -MemberType NoteProperty `
                -Name "database_sync" `
                -Value ([PSCustomObject]@{
                    status     = "STORED"
                    table      = "runtime_events"
                    message_id = $messageId
                    synced_at  = [DateTime]::UtcNow.ToString("o")
                    verified   = $true
                }) `
                -Force

            $patchedJson = $message |
                ConvertTo-Json -Depth 50

            $tempPath = (
                $file.FullName + "." +
                [Guid]::NewGuid().ToString("N") + ".tmp"
            )

            [System.IO.File]::WriteAllText(
                $tempPath,
                $patchedJson,
                $utf8
            )

            # Atomic replacement with backup.
            if ([System.IO.File]::Exists($file.FullName)) {

                $backupPath = $file.FullName + ".bak"

                [System.IO.File]::Replace(
                    $tempPath,
                    $file.FullName,
                    $backupPath
                )

                $tempPath = $null

                if ([System.IO.File]::Exists($backupPath)) {
                    Remove-Item `
                        -LiteralPath $backupPath `
                        -Force `
                        -ErrorAction SilentlyContinue
                }
            }

        }
        catch {

            $err = $_
            $statusCode = $null
            $responseBody = ""

# Safely extract ErrorDetails.
if ($null -ne $err.ErrorDetails) {

    $responseBody = [string]$err.ErrorDetails.ToString()
}

# Fallback to the original exception message.
if ([string]::IsNullOrWhiteSpace($responseBody)) {

    if ($null -ne $err.Exception) {
        $responseBody = [string]$err.Exception.Message
    }
}

# Final fallback.
if ([string]::IsNullOrWhiteSpace($responseBody)) {

    $responseBody = [string]$err.ToString()
}

            try {

if (
    $null -ne $err.Exception -and
    $null -ne $err.Exception.Response
) {

    $statusCode = [int]$err.Exception.Response.StatusCode

                    if ([string]::IsNullOrWhiteSpace($responseBody)) {

                        $stream = $err.Exception.Response.GetResponseStream()

                        if ($null -ne $stream) {
                            $reader = New-Object System.IO.StreamReader($stream)

                            try {
                                $responseBody = $reader.ReadToEnd()
                            }
                            finally {
                                $reader.Dispose()
                            }
                        }
                    }
                }
            }
            catch {
                # Preserve original error.
            }

            if (
                -not [string]::IsNullOrWhiteSpace($tempPath) -and
                [System.IO.File]::Exists($tempPath)
            ) {
                Remove-Item `
                    -LiteralPath $tempPath `
                    -Force `
                    -ErrorAction SilentlyContinue
            }

            $errorMessage = Sanitize-Text (
                [string]$err.Exception.Message
            )

            $responseBody = Sanitize-Text $responseBody

            if ([string]::IsNullOrWhiteSpace($responseBody)) {
                $responseBody = "(No response body available)"
            }

            Log-Error `
                "FEEDBACK_PROCESS_FAIL" (
                "File=$($file.Name); " +
                "Exception=$errorMessage; " +
                "Response=$responseBody"
            )
        }
    }
}

#==========================================================
# INGEST COMMAND
# =========================================================

function Ingest-Command {

    param(
        [object]$Command,
        [string]$Source
    )

    try {

        if (
            [string]::IsNullOrWhiteSpace(
                $Command.command_id
            )
        ) {

            Log `
                "ERROR" `
                "INVALID_COMMAND" `
                "Missing command_id"

            return
        }

        $CommandId =
            $Command.command_id.Trim()

        if (Has-Lock $CommandId) {
            return
        }

        $locked =
            Create-Lock `
                $CommandId

        if (-not $locked) {
            return
        }

        # =================================================
        # WRITE LOCAL INGRESSION
        # =================================================

        $ingressFile =
            Join-Path `
                $Ingress `
                "$CommandId.json"

        $stage = "WRITE_INGRESS"

        $Command |
            ConvertTo-Json -Depth 100 |
            Set-Content `
                -Path $ingressFile `
                -Encoding UTF8

        # =================================================
        # EARLY ACKNOWLEDGEMENT
        # =================================================

        $stage = "REMOTE_ACK"

        Update-RemoteCommand `
            -CommandId $CommandId `
            -Updates @{

                status = "ingested"

                engine = "listener"

                execution = @{
                    mode = "async"
                    phase = "listener"
                    state = "ingested"
                    progress = 5
                }

                notes = @(
                    @{
                        level = "info"
                        message = "Command persisted locally and waiting for queue processing."
                        timestamp = Get-UtcTimestamp
                    }
                )
            } | Out-Null

        Log `
            "INFO" `
            "INGESTED" `
            "$CommandId [$Source]"
    }
    catch {

        $message =
            Sanitize-Text `
                $_.Exception.Message

        Log-Error `
            "COMMAND_INGEST_FAIL" `
            $stage `
            $message `
            "CommandId=$CommandId"
    }

}

# =========================================================
# SIGNAL SYNC
# =========================================================

function Sync-StateSignals {

    try {

        $files =
            Get-ChildItem `
                -Path $Signals `
                -Filter "*.json" `
                -File `
                -ErrorAction SilentlyContinue

        foreach ($file in $files) {

            try {

                $signal =
                    Get-Content `
                        -Raw `
                        $file.FullName |
                    ConvertFrom-Json

                if (
                    [string]::IsNullOrWhiteSpace(
                        $signal.command_id
                    )
                ) {

                    Move-Item `
                        $file.FullName `
                        (Join-Path $Deadletter $file.Name) `
                        -Force

                    continue
                }

                if ($null -eq $signal.updates) {

                    Move-Item `
                        $file.FullName `
                        (Join-Path $Deadletter $file.Name) `
                        -Force

                    continue
                }

# ==========================================
# NORMALIZE SIGNAL UPDATES
# ==========================================

$updates = @{}

foreach (
    $property in
    $signal.updates.PSObject.Properties
) {

    $updates[
        $property.Name
    ] = $property.Value
}

# -------------------------------------------------
# READ AND NORMALIZE LIFECYCLE STATUS
# -------------------------------------------------

$status = [string]$updates["status"]
$status = $status.Trim().ToLowerInvariant()

# Queue writes the same execution signal file for
# "running" and then overwrites it with its final state.
# Never consume/move an intermediate state as a failure.
if ([string]::IsNullOrWhiteSpace($status)) {
    Move-Item `
        -LiteralPath $file.FullName `
        -Destination (Join-Path $Deadletter $file.Name) `
        -Force

    Log `
        "ERROR" `
        "SIGNAL_INVALID_STATUS" `
        "$($signal.command_id) => status is missing"

    continue
}

if ($status -in @(
    "queued",
    "pending",
    "ingested",
    "running",
    "processing"
)) {

    continue
}

# Unknown states are invalid signals, not failures.
if ($status -notin @(
    "completed",
    "failed",
    "timeout",
    "blocked"
)) {
    Move-Item `
        -LiteralPath $file.FullName `
        -Destination (Join-Path $Deadletter $file.Name) `
        -Force

    Log `
        "WARN" `
        "SIGNAL_INVALID_STATUS" `
        "$($signal.command_id) => $status"

    continue
}

$patched =
    Update-RemoteCommand `
        -CommandId $signal.command_id `
        -Updates $updates

                if (-not $patched) {

                    continue
                }

                    Release-Lock `
                        $signal.command_id

                    if ($status -eq "completed") {
                        $destination = Join-Path $Archive $file.Name
                    }
                    else {
                        $destination = Join-Path $Failed $file.Name
                    }

                Move-Item `
                    -LiteralPath $file.FullName `
                    -Destination $destination `
                    -Force

                Log `
                    "INFO" `
                    "STATE_SYNC" `
                    "$($signal.command_id) => $status"
            }
            catch {

                $message =
                    Sanitize-Text `
                        $_.Exception.Message

                Log `
                    "ERROR" `
                    "SIGNAL_SYNC_FAIL" `
                    "$($file.Name) => $message"
            }
        }
    }
    catch {

        $message =
            Sanitize-Text `
                $_.Exception.Message

        Log-Error `
            "SIGNAL_SYNC" `
            "UNHANDLED" `
            $message `
            "File=$($file.Name); CommandId=$($signal.command_id)"
    }
}

# =========================================================
# FETCH REMOTE COMMANDS
# =========================================================

function Fetch-RemoteCommands {

    try {

        $url =
            (
                "$SupabaseUrl/rest/v1/commands" +
                "?machine_id=eq.$MachineId" +
                "&status=eq.pending" +
                "&order=created_at.asc" +
                "&limit=25"
            )

        return Invoke-RestMethod `
            -Uri $url `
            -Headers $Headers `
            -Method GET `
            -ErrorAction Stop
    }
    catch {

        return @()
    }
}

# =========================================================
# LOCAL COMMANDS
# =========================================================

function Process-LocalCommands {

    $files =
        Get-ChildItem `
            -Path $Incoming `
            -Filter "*.json" `
            -File `
            -ErrorAction SilentlyContinue

    foreach ($file in $files) {

        try {

            $command =
                Get-Content `
                    -Raw `
                    $file.FullName |
                ConvertFrom-Json

            Ingest-Command `
                -Command $command `
                -Source "local"

            Remove-Item `
                $file.FullName `
                -Force `
                -ErrorAction SilentlyContinue
        }
        catch {

            $message =
                Sanitize-Text `
                    $_.Exception.Message

            Log `
                "ERROR" `
                "LOCAL_COMMAND_FAIL" `
                "$($file.Name) => $message"
        }
    }
}

# =========================================================
# START
# =========================================================

Log `
    "INFO" `
    "START" `
    "Listener Engine Online"

# =========================================================
# MAIN LOOP
# Isolated service execution and precise error diagnostics
# =========================================================

function Invoke-ListenerService {

    param(
        [Parameter(Mandatory = $true)]
        [string]$ServiceName,

        [Parameter(Mandatory = $true)]
        [scriptblock]$Action
    )

    try {

        & $Action

        return $true
    }
    catch {

        $errorRecord = $_
        $exception = $errorRecord.Exception

        $errorMessage = "Unknown error."
        $errorType = "Unknown"
        $errorLocation = "Unknown"
        $errorLine = 0

        if ($null -ne $exception) {

            $errorMessage = [string]$exception.Message
            $errorType = $exception.GetType().FullName
        }

        if ($null -ne $errorRecord.InvocationInfo) {

            $errorLocation = [string](
                $errorRecord.InvocationInfo.PositionMessage
            )

            $errorLine = [int](
                $errorRecord.InvocationInfo.ScriptLineNumber
            )
        }

        $errorMessage = Sanitize-Text $errorMessage

        $diagnostic = (
            "Service=$ServiceName; " +
            "ErrorType=$errorType; " +
            "Line=$errorLine; " +
            "Location=$errorLocation; " +
            "Error=$errorMessage"
        )

        try {

            Log `
                "ERROR" `
                "LISTENER_SERVICE_FAIL" `
                $diagnostic
        }
        catch {
            # Logging failure must not terminate the listener.
        }

        return $false
    }
}

while ($true) {

    # -----------------------------------------------------
    # 1. REMOTE COMMANDS
    # -----------------------------------------------------

    Invoke-ListenerService `
        -ServiceName "REMOTE_COMMANDS" `
        -Action {

            $remoteCommands = Fetch-RemoteCommands

            foreach ($command in $remoteCommands) {

                Ingest-Command `
                    -Command $command `
                    -Source "remote"
            }
        }

    # -----------------------------------------------------
    # 2. LOCAL COMMANDS
    # -----------------------------------------------------

    Invoke-ListenerService `
        -ServiceName "LOCAL_COMMANDS" `
        -Action {

            Process-LocalCommands
        }

    # -----------------------------------------------------
    # 3. STATE SIGNALS
    # -----------------------------------------------------

    Invoke-ListenerService `
        -ServiceName "STATE_SIGNALS" `
        -Action {

            Sync-StateSignals
        }

    # -----------------------------------------------------
    # 4. RESPONSE OUTPUT -> SUPABASE
    # -----------------------------------------------------

    Invoke-ListenerService `
        -ServiceName "RESPONSE_OUTPUT" `
        -Action {

            Process-ResponseOutput
        }

    Start-Sleep -Seconds 2
}