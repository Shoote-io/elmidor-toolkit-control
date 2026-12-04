Set-StrictMode -Version 2.0
$ErrorActionPreference = "Stop"

# ============================================================
# KAYA PERSONAL OS
# YouTube OAuth Authorization
# ============================================================

$credentialsPath = "C:\KAYA\ENTITY\PROFILE\PERSONAL-OS\SYSTEM\permissions\youtube_credentials.json"

# ------------------------------------------------------------
# 1. Validate credentials file
# ------------------------------------------------------------

if (!(Test-Path -LiteralPath $credentialsPath -PathType Leaf)) {
    throw "YOUTUBE_CREDENTIALS_FILE_NOT_FOUND"
}

try {
    $credentials = Get-Content `
        -LiteralPath $credentialsPath `
        -Raw `
        -Encoding UTF8 |
        ConvertFrom-Json
}
catch {
    throw "YOUTUBE_CREDENTIALS_JSON_INVALID"
}

# ------------------------------------------------------------
# 2. Read OAuth configuration
# ------------------------------------------------------------

$clientId = [string]$credentials.client_id
$clientSecret = [string]$credentials.client_secret
$authUri = [string]$credentials.auth_uri
$tokenUri = [string]$credentials.token_uri
$scope = [string]$credentials.scope

if ([string]::IsNullOrWhiteSpace($clientId)) {
    throw "OAUTH_CLIENT_ID_MISSING"
}

if ([string]::IsNullOrWhiteSpace($clientSecret)) {
    throw "OAUTH_CLIENT_SECRET_MISSING"
}

if ([string]::IsNullOrWhiteSpace($authUri)) {
    $authUri = "https://accounts.google.com/o/oauth2/v2/auth"
}

if ([string]::IsNullOrWhiteSpace($tokenUri)) {
    $tokenUri = "https://oauth2.googleapis.com/token"
}

if ([string]::IsNullOrWhiteSpace($scope)) {
    $scope = "https://www.googleapis.com/auth/youtube.upload"
}

# ------------------------------------------------------------
# 3. Choose an available localhost port
# ------------------------------------------------------------

$tcp = New-Object System.Net.Sockets.TcpListener(
    [System.Net.IPAddress]::Loopback,
    0
)

$tcp.Start()

$port = (
    [System.Net.IPEndPoint]$tcp.LocalEndpoint
).Port

$tcp.Stop()

$redirectUri = "http://127.0.0.1:$port/"

# ------------------------------------------------------------
# 4. Create HTTP callback listener
# ------------------------------------------------------------

$listener = New-Object System.Net.HttpListener
$listener.Prefixes.Add($redirectUri)

# ------------------------------------------------------------
# 5. Generate OAuth state
# ------------------------------------------------------------

$stateBytes = New-Object byte[] 32

$rng = [System.Security.Cryptography.RandomNumberGenerator]::Create()

try {
    $rng.GetBytes($stateBytes)
}
finally {
    $rng.Dispose()
}

$state = [Convert]::ToBase64String($stateBytes).
    TrimEnd([char]'=').
    Replace('+','-').
    Replace('/','_')

# ------------------------------------------------------------
# 6. Build Google OAuth authorization URL
# ------------------------------------------------------------

$params = @{
    client_id              = $clientId
    redirect_uri           = $redirectUri
    response_type          = "code"
    scope                  = $scope
    access_type            = "offline"
    prompt                 = "consent"
    include_granted_scopes = "true"
    state                  = $state
}

$query = (
    $params.GetEnumerator() |
    ForEach-Object {
        [Uri]::EscapeDataString([string]$_.Key) +
        "=" +
        [Uri]::EscapeDataString([string]$_.Value)
    }
) -join "&"

$authUrl = "$authUri?$query"

# ------------------------------------------------------------
# 7. OAuth flow
# ------------------------------------------------------------

try {

    $listener.Start()

    Write-Host ""
    Write-Host "============================================" `
        -ForegroundColor Cyan
    Write-Host " KAYA PERSONAL OS - YOUTUBE AUTHORIZATION" `
        -ForegroundColor Cyan
    Write-Host "============================================" `
        -ForegroundColor Cyan
    Write-Host ""

    Write-Host "Ap louvri Google pou otorizasyon YouTube..." `
        -ForegroundColor Cyan

    Write-Host ""
    Write-Host "Callback:"
    Write-Host $redirectUri

    Write-Host ""
    Write-Host "Si navigatè a pa louvri otomatikman,"
    Write-Host "ouvri URL sa a sou menm òdinatè a:"
    Write-Host ""
    Write-Host $authUrl `
        -ForegroundColor DarkGray
    Write-Host ""

    Start-Process $authUrl

    # --------------------------------------------------------
    # 8. Wait for Google callback
    # --------------------------------------------------------

    $asyncResult = $listener.BeginGetContext($null, $null)

    if (!$asyncResult.AsyncWaitHandle.WaitOne(180000)) {
        throw "OAUTH_CALLBACK_TIMEOUT"
    }

    $context = $listener.EndGetContext($asyncResult)

    $request = $context.Request
    $response = $context.Response

    # --------------------------------------------------------
    # 9. Read callback parameters
    # --------------------------------------------------------

    $returnedState = [string]$request.QueryString["state"]
    $code = [string]$request.QueryString["code"]
    $oauthError = [string]$request.QueryString["error"]

    # --------------------------------------------------------
    # 10. Respond to browser
    # --------------------------------------------------------

    if ($oauthError) {

        $pageText = @"
Otorizasyon YouTube echwe.

Ou ka fèmen fenèt sa a epi retounen nan KAYA.
"@

    }
    else {

        $pageText = @"
Otorizasyon YouTube fini.

Ou ka fèmen fenèt sa a epi retounen nan KAYA.
"@

    }

    $pageBytes = [Text.Encoding]::UTF8.GetBytes(
        "<html>
        <meta charset='utf-8'>
        <body>
        <h2>$pageText</h2>
        </body>
        </html>"
    )

    $response.ContentType = "text/html; charset=utf-8"
    $response.ContentLength64 = $pageBytes.Length

    $response.OutputStream.Write(
        $pageBytes,
        0,
        $pageBytes.Length
    )

    $response.Close()

    # --------------------------------------------------------
    # 11. Validate OAuth result
    # --------------------------------------------------------

    if ($oauthError) {
        throw ("GOOGLE_OAUTH_DENIED: " + $oauthError)
    }

    if ($returnedState -ne $state) {
        throw "OAUTH_STATE_VALIDATION_FAILED"
    }

    if ([string]::IsNullOrWhiteSpace($code)) {
        throw "OAUTH_AUTHORIZATION_CODE_MISSING"
    }

    # --------------------------------------------------------
    # 12. Exchange authorization code for tokens
    # --------------------------------------------------------

    Write-Host "Authorization code resevwa." `
        -ForegroundColor Green

    Write-Host "Ap mande Google token..." `
        -ForegroundColor Cyan

    $tokenBody = @{
        code          = $code
        client_id     = $clientId
        client_secret = $clientSecret
        redirect_uri  = $redirectUri
        grant_type    = "authorization_code"
    }

    $tokenResponse = Invoke-RestMethod `
        -Method Post `
        -Uri $tokenUri `
        -ContentType "application/x-www-form-urlencoded" `
        -Body $tokenBody

    # --------------------------------------------------------
    # 13. Validate refresh token
    # --------------------------------------------------------

    $refreshToken = [string]$tokenResponse.refresh_token

    if ([string]::IsNullOrWhiteSpace($refreshToken)) {
        throw "REFRESH_TOKEN_NOT_RETURNED_REAUTHORIZE_AND_CHECK_CONSENT"
    }

    # --------------------------------------------------------
    # 14. Store refresh token in Windows environment
    # --------------------------------------------------------

    [Environment]::SetEnvironmentVariable(
        "KAYA_YOUTUBE_REFRESH_TOKEN",
        $refreshToken,
        "User"
    )

    $env:KAYA_YOUTUBE_REFRESH_TOKEN = $refreshToken

    # --------------------------------------------------------
    # 15. Update Personal OS credentials JSON
    # --------------------------------------------------------

    $credentials.refresh_token = $refreshToken

    if ($tokenResponse.token_type) {
        $credentials.token_type = [string]$tokenResponse.token_type
    }
    else {
        $credentials.token_type = "Bearer"
    }

    $credentials.scope = $scope

    if ($tokenResponse.expires_in) {

        $expiryDate = (
            [DateTimeOffset]::UtcNow.AddSeconds(
                [double]$tokenResponse.expires_in
            )
        ).ToUnixTimeMilliseconds()

        $credentials.expiry_date = $expiryDate
    }
    else {
        $credentials.expiry_date = 0
    }

    $credentials.status = "AUTHORIZED"

    # --------------------------------------------------------
    # 16. Write updated JSON
    # --------------------------------------------------------

    $json = $credentials |
        ConvertTo-Json -Depth 20

    Set-Content `
        -LiteralPath $credentialsPath `
        -Value $json `
        -Encoding UTF8

    # --------------------------------------------------------
    # 17. Success
    # --------------------------------------------------------

    Write-Host ""
    Write-Host "============================================" `
        -ForegroundColor Green
    Write-Host " YOUTUBE AUTHORIZATION SUCCESSFUL" `
        -ForegroundColor Green
    Write-Host "============================================" `
        -ForegroundColor Green
    Write-Host ""

    Write-Host "Credentials file updated:"
    Write-Host $credentialsPath

    Write-Host ""

    Write-Host "Windows User Environment:"
    Write-Host "KAYA_YOUTUBE_REFRESH_TOKEN = CONFIGURED" `
        -ForegroundColor Green

    Write-Host ""

    Write-Host "JSON status:"
    Write-Host "AUTHORIZED" `
        -ForegroundColor Green

    Write-Host ""

    Write-Host "Refresh token pa te enprime sou ekran an."

}
finally {

    if ($listener.IsListening) {
        $listener.Stop()
    }

    $listener.Close()
}