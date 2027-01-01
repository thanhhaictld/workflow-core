#Requires -Version 7.0
<#
  Read-only code-first workflow metadata review.
  Version schema snapshots are descriptive: no lifecycle or default selection
  should change how code-first workflow execution works.
#>
[CmdletBinding()]
param(
    [string] $ApiUrl = 'http://127.0.0.1:5000'
)
Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
$RootUrl = $ApiUrl.TrimEnd('/')
$Name = 'tenant-onboarding-versioned'

function Request([string] $Path, [string] $Method = 'GET', [object] $Body = $null) {
    $args = @{ Uri = "$RootUrl/api/$Path"; Method = $Method }
    if ($null -ne $Body) {
        $args.ContentType = 'application/json'
        $args.Body = ($Body | ConvertTo-Json -Compress)
    }
    return Invoke-RestMethod @args
}
function Expect-Http([int] $Expected, [string] $Path, [string] $Method, [object] $Body) {
    $json = $Body | ConvertTo-Json -Compress
    $response = Invoke-WebRequest -Uri "$RootUrl/api/$Path" -Method $Method -ContentType 'application/json' -Body $json -SkipHttpErrorCheck
    if ([int]$response.StatusCode -ne $Expected) {
        throw "Expected HTTP $Expected for $Method $Path; got $($response.StatusCode): $($response.Content)"
    }
}
$null = Request 'manage/capabilities'
$index = Request 'definitions'
$versions = @($index.versions | Where-Object { $_.definitionId -eq $Name })
if ($versions.Count -ne 2) { throw "Expected archived metadata for v1/v2, got $($versions.Count)" }
$originalHash = ($versions | Where-Object version -eq 1).schemaSha256
$diff = Request "definitions/$Name/diff?from=1&to=2"
if ($diff.changes.Count -lt 1) { throw 'Version metadata differs but structural diff is empty' }
if (-not @($diff.changes | Where-Object {
    $_.path -match '^steps/' -and ($_.after -match 'ConfigureAccessStep')
}).Count) {
    throw 'Diff must show ConfigureAccessStep added by the C# v2 workflow'
}
$schema = Request "definitions/$Name/versions/1"
if ($schema.schemaSha256 -ne $originalHash) { throw 'Metadata fingerprint mismatch' }
if ($null -ne $schema.PSObject.Properties['lifecycle'] -or
    $null -ne $schema.PSObject.Properties['isDefault']) {
    throw 'Metadata API must not expose version governance state'
}
$immutable = Request "definitions/$Name/versions/1"
if ($immutable.schemaSha256 -ne $originalHash) { throw 'Archived metadata was mutated' }
# The old management routes must not be able to publish or change code-first versions.
Expect-Http 404 "definitions/$Name/versions/1/default" 'POST' @{}
Expect-Http 404 "definitions/$Name/versions/1/lifecycle" 'PUT' @{ lifecycle = 'Deprecated' }
Write-Host 'Read-only code-first version snapshots and structural metadata diff passed.'
