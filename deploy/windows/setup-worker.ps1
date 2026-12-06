[CmdletBinding()]
param(
    [Parameter(Mandatory)][string]$WorkerId,
    [Parameter(Mandatory)][string]$ControlUrl,
    [string]$Root = (Join-Path $env:LOCALAPPDATA 'AI-Cluster'),
    [Parameter(Mandatory)][string]$ReleaseBaseUrl,
    [Parameter(Mandatory)][string]$PinnedPublicKey,
    [Parameter(Mandatory)][ValidatePattern('^[a-fA-F0-9]{64}$')][string]$PinnedPublicKeySha256,
    [switch]$InstallService,
    [switch]$ValidateOnly
)

$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest

$DownloadPolicy = @'
{
  "curl_min_version": "8.4.0",
  "manifest_max_bytes": 65536,
  "signature_bytes": 64,
  "release_max_bytes": 536870912,
  "curl_args": ["--disable", "--fail", "--silent", "--show-error", "--proto", "=https", "--max-redirs", "0", "--connect-timeout", "10", "--max-time", "300", "--write-out", "%{http_code}"]
}
'@ | ConvertFrom-Json

function Receive-BoundedHttpsFile {
    param([string]$Url, [string]$Path, [long]$MaxBytes, [long]$ExactBytes = 0)
    $arguments = @($DownloadPolicy.curl_args) + @('--max-filesize', [string]$MaxBytes, '--output', $Path, '--url', $Url)
    try {
        $status = (& $curl @arguments) -join ''
        if ($LASTEXITCODE -ne 0 -or $status -ne '200') { throw 'Bounded HTTPS release download failed' }
        $length = (Get-Item -LiteralPath $Path).Length
        if ($length -gt $MaxBytes -or ($ExactBytes -gt 0 -and $length -ne $ExactBytes)) { throw 'Invalid release download length' }
    } catch {
        Remove-Item -LiteralPath $Path -Force -ErrorAction SilentlyContinue
        throw
    }
}

function Assert-WorkerInputs {
    param([string]$Id, [string]$Url, [string]$DataRoot, [string]$ProfileRoot)
    if ($Id -cnotmatch '\A[A-Za-z0-9][A-Za-z0-9_-]{0,63}\z') { throw 'WorkerId must be 1-64 ASCII letters, digits, underscores or hyphens, starting with a letter or digit' }
    $uri = [Uri]$Url
    if (-not $uri.IsAbsoluteUri -or $uri.Scheme -ne 'wss' -or -not $uri.Host -or $uri.UserInfo -or $uri.Query -or $uri.Fragment -or $Url -match '[\x00-\x1f\x7f]') {
        throw 'ControlUrl must use WSS without userinfo, query, fragment or control characters'
    }
    if ($DataRoot -match '[%"\x00-\x1f\x7f]' -or $DataRoot -notmatch '^[a-zA-Z]:\\[^\\]' -or $DataRoot -match '(^|\\)(\.|\.\.|Windows|Program Files( \(x86\))?|ProgramData|Recovery|\$Recycle.Bin|System Volume Information)(\\|$)' -or $DataRoot -match '(^|\\)[^\\]*[. ](\\|$)' -or $DataRoot.Substring(2).Contains(':')) {
        throw 'Unsafe worker root: use a dedicated local data directory without system folders, traversal, %, quotes or controls'
    }
    if ($DataRoot -match '(^|\\)(CON|PRN|AUX|NUL|COM[1-9]|LPT[1-9])(\.[^\\]*)?(\\|$)') { throw 'Worker root cannot contain Windows device names' }
    $full = [IO.Path]::GetFullPath($DataRoot).TrimEnd('\')
    if ($full -match '^[a-zA-Z]:\\Users(\\|$)' -and -not $full.StartsWith($ProfileRoot.TrimEnd('\') + '\', [StringComparison]::OrdinalIgnoreCase)) {
        throw 'Worker root cannot be the profile root or another user profile'
    }
    $cursor = $full
    while ($cursor) {
        if (Test-Path -LiteralPath $cursor) {
            if ((Get-Item -LiteralPath $cursor -Force).Attributes -band [IO.FileAttributes]::ReparsePoint) { throw 'Worker path contains a reparse point' }
        }
        $cursor = Split-Path -Path $cursor -Parent
    }
    return $full
}

$Root = Assert-WorkerInputs $WorkerId $ControlUrl $Root $env:USERPROFILE
$release = [Uri]$ReleaseBaseUrl
if (-not $release.IsAbsoluteUri -or $release.Scheme -ne 'https' -or $release.UserInfo -or $release.Query -or $release.Fragment) { throw 'ReleaseBaseUrl must be HTTPS without userinfo, query or fragment' }
if (-not (Test-Path -LiteralPath $PinnedPublicKey -PathType Leaf)) { throw 'Provide a trusted local Ed25519 SPKI PEM key' }
if ((Get-FileHash -LiteralPath $PinnedPublicKey -Algorithm SHA256).Hash -ne $PinnedPublicKeySha256) { throw 'Pinned public key SHA256 mismatch' }
if ($ValidateOnly) { Write-Output "Validated $WorkerId root and release inputs; no host changes made"; return }

$identity = [Security.Principal.WindowsIdentity]::GetCurrent()
if ($identity.Groups.Value -contains 'S-1-5-32-544') { throw 'Run setup as the authorized standard worker account, not an administrator account' }
$curl = (Get-Command curl.exe -CommandType Application -ErrorAction Stop).Source
$curlVersion = & $curl --disable --version
if ($LASTEXITCODE -ne 0 -or $curlVersion[0] -notmatch '^curl (\d+\.\d+\.\d+)\b') { throw 'A trusted preinstalled curl >= 8.4.0 is required' }
if ([version]$Matches[1] -lt [version]$DownloadPolicy.curl_min_version) { throw 'curl >= 8.4.0 is required to bound responses without Content-Length' }
$openssl = (Get-Command openssl.exe -CommandType Application -ErrorAction Stop).Source
$keyDescription = & $openssl pkey -pubin -in $PinnedPublicKey -text -noout
if ($LASTEXITCODE -ne 0 -or ($keyDescription -join "`n") -notmatch '^ED25519 Public-Key:') { throw 'The pinned release key must be Ed25519' }
$gpu = & nvidia-smi --query-gpu=name,driver_version,memory.total --format=csv,noheader,nounits
if ($LASTEXITCODE -ne 0 -or -not $gpu) { throw 'NVIDIA driver / GPU preflight failed' }
$control = [Uri]$ControlUrl
$tcp = [Net.Sockets.TcpClient]::new()
try {
    $connect = $tcp.ConnectAsync($control.DnsSafeHost, $control.Port)
    if (-not $connect.Wait(10000)) { throw 'Outbound control-plane TCP connection timed out' }
    $connect.GetAwaiter().GetResult()
} finally { $tcp.Dispose() }

$temporary = Join-Path ([IO.Path]::GetTempPath()) ('forest-release-' + [Guid]::NewGuid().ToString('N'))
New-Item -ItemType Directory -Path $temporary | Out-Null
try {
    $manifest = Join-Path $temporary 'release.json'
    $signature = Join-Path $temporary 'release.json.sig'
    $binary = Join-Path $temporary '9r-windows-x64.exe'
    Receive-BoundedHttpsFile ($ReleaseBaseUrl.TrimEnd('/') + '/release.json') $manifest $DownloadPolicy.manifest_max_bytes
    Receive-BoundedHttpsFile ($ReleaseBaseUrl.TrimEnd('/') + '/release.json.sig') $signature $DownloadPolicy.signature_bytes $DownloadPolicy.signature_bytes
    & $openssl pkeyutl -verify -pubin -inkey $PinnedPublicKey -rawin -in $manifest -sigfile $signature
    if ($LASTEXITCODE -ne 0) { throw 'Ed25519 release signature verification failed' }
    $signed = Get-Content -LiteralPath $manifest -Raw | ConvertFrom-Json
    if ($signed.format -ne 'forest-release-v1' -or $signed.filename -cne '9r-windows-x64.exe' -or $signed.sha256 -notmatch '^[a-fA-F0-9]{64}$' -or
        ($signed.bytes -isnot [int] -and $signed.bytes -isnot [long]) -or $signed.bytes -le 0 -or $signed.bytes -gt $DownloadPolicy.release_max_bytes) { throw 'Invalid signed release manifest: bytes must be an integer from 1 through 536870912' }
    Receive-BoundedHttpsFile ($ReleaseBaseUrl.TrimEnd('/') + '/9r-windows-x64.exe') $binary $signed.bytes $signed.bytes
    if ((Get-FileHash -LiteralPath $binary -Algorithm SHA256).Hash -ne $signed.sha256) { throw 'Release binary SHA256 mismatch' }
    if (Test-Path -LiteralPath (Join-Path $Root 'config\worker.json')) { throw 'Worker already initialized; use the signed upgrade procedure instead' }
    $Root = Assert-WorkerInputs $WorkerId $ControlUrl $Root $env:USERPROFILE
    New-Item -ItemType Directory -Path $Root -Force | Out-Null
    $acl = [Security.AccessControl.DirectorySecurity]::new()
    $acl.SetAccessRuleProtection($true, $false)
    $acl.AddAccessRule([Security.AccessControl.FileSystemAccessRule]::new($identity.User, 'FullControl', 'ContainerInherit,ObjectInherit', 'None', 'Allow'))
    # Persist the modified DACL without requesting audit-security privileges.
    [IO.Directory]::SetAccessControl($Root, $acl)
    & $binary worker init --worker-id $WorkerId --control-url $ControlUrl --root $Root
    if ($LASTEXITCODE -ne 0) { throw 'Worker initialization / DPAPI preflight failed' }
    if (Test-Path -LiteralPath (Join-Path $Root 'config\deployment-public.pem')) { throw 'Pinned worker key already exists; refusing to overwrite it' }
    Copy-Item -LiteralPath $PinnedPublicKey -Destination (Join-Path $Root 'config\deployment-public.pem')
    if ($InstallService) {
        & (Join-Path $Root 'bin\9r.exe') worker install-service --config (Join-Path $Root 'config\worker.json')
        if ($LASTEXITCODE -ne 0) { throw 'Worker startup task registration stage failed; review the numeric registration exception HResult above if present. No alternate logon mode was attempted.' }
    }
} finally {
    Remove-Item -LiteralPath $temporary -Recurse -Force
}
