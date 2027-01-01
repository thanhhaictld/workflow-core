#Requires -Version 7.0
[CmdletBinding()]
param(
    [string]$ApiUrl = $env:WFC_HUB_URL,
    [string]$HubToken = $env:WFC_HUB_AUTH_TOKEN,
    [int]$TimeoutSeconds = 90
)
$ErrorActionPreference = 'Stop'
if ([string]::IsNullOrWhiteSpace($ApiUrl)) { $ApiUrl = 'http://127.0.0.1:5100' }
if ([string]::IsNullOrWhiteSpace($HubToken)) { throw 'Set WFC_HUB_AUTH_TOKEN for the local Hub' }
$headers = @{ Authorization = "Bearer $HubToken" }
$runId = 'multi-language-' + [guid]::NewGuid().ToString('N')
$body = @{
    hubId = 'go-experiment'
    definitionId = 'dotnet-calls-go'
    version = 1
    idempotencyKey = $runId
    input = @{ value = 21; failFirst = $false }
}
function Get-HubJson([string]$Path) {
    $response = Invoke-WebRequest -Uri "$ApiUrl/api/hub/$Path" -Headers $headers `
        -TimeoutSec 10 -SkipHttpErrorCheck
    if ($response.StatusCode -eq 404) { return $null }
    if ($response.StatusCode -lt 200 -or $response.StatusCode -ge 300) {
        throw "Hub GET $Path returned HTTP $($response.StatusCode): $($response.Content)"
    }
    return $response.Content | ConvertFrom-Json
}
$id = (Invoke-RestMethod -Uri "$ApiUrl/api/hub/workflows" -Method Post -Headers $headers `
    -ContentType 'application/json' -Body ($body | ConvertTo-Json -Depth 10) -TimeoutSec 15).workflowId
$deadline = [DateTime]::UtcNow.AddSeconds($TimeoutSeconds)
$workflow = $null
do {
    $workflow = Get-HubJson "workflows/$id"
    if ($null -ne $workflow -and $workflow.state -in @('Complete', 'Failed', 'Terminated')) { break }
    Start-Sleep -Milliseconds 250
} while ([DateTime]::UtcNow -lt $deadline)
if ($null -eq $workflow -or $workflow.state -ne 'Complete') {
    $state = if ($null -eq $workflow) { 'not visible' } else { $workflow.state }
    throw "Workflow $id did not complete; final state: $state"
}
# Poll the general workflow state first; the native snapshot may lag the terminal row briefly.
$runtimeDeadline = [DateTime]::UtcNow.AddSeconds(10)
$runtime = $null
do {
    $runtime = Get-HubJson "workflows/$id/native-runtime"
    if ($null -ne $runtime) { break }
    Start-Sleep -Milliseconds 100
} while ([DateTime]::UtcNow -lt $runtimeDeadline)
if ($null -eq $runtime -or $runtime.status -ne 'Complete') {
    throw "Workflow $id completed but its native runtime is not available"
}
$data = $runtime.snapshot.data
if ([long]$data.doubled -ne 42 -or $data.runtime -ne 'go') {
    throw "Unexpected Go activity result: doubled=$($data.doubled), runtime=$($data.runtime)"
}
Write-Output "PASS: .NET workflow $id received doubled=$($data.doubled) runtime=$($data.runtime) from Go"
