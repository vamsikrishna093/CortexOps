$ErrorActionPreference = 'Stop'

$root = Split-Path -Parent $PSScriptRoot
$envFile = Join-Path $root '.env'
$dataFile = Join-Path $root 'sample-data\aiops_metrics.jsonl'
$savedSearchName = 'aiops_local_metrics_rollup'
$savedSearchNameEncoded = [System.Uri]::EscapeDataString($savedSearchName)

if (-not (Test-Path $envFile)) {
    throw '.env not found. Create it from .env.example first.'
}

if (-not (Test-Path $dataFile)) {
    throw 'sample-data/aiops_metrics.jsonl not found.'
}

$envValues = @{}
Get-Content $envFile | ForEach-Object {
    if ($_ -match '^\s*#' -or $_ -match '^\s*$') {
        return
    }

    $parts = $_ -split '=', 2
    if ($parts.Count -eq 2) {
        $envValues[$parts[0].Trim()] = $parts[1].Trim()
    }
}

$splunkPassword = $envValues['SPLUNK_PASSWORD']
$hecToken = $envValues['SPLUNK_HEC_TOKEN']

if (-not $splunkPassword) {
    throw 'SPLUNK_PASSWORD is missing in .env.'
}

if (-not $hecToken) {
    throw 'SPLUNK_HEC_TOKEN is missing in .env.'
}

[Net.ServicePointManager]::SecurityProtocol = [Net.SecurityProtocolType]::Tls12

$hecUri = 'https://localhost:8088/services/collector/event'
$mgmtBaseUri = 'https://localhost:8089/servicesNS/admin/search'

function Invoke-CurlRequest {
    param(
        [Parameter(Mandatory = $true)]
        [string[]]$Arguments
    )

    $responseFile = [System.IO.Path]::GetTempFileName()

    try {
        $statusCode = & curl.exe @Arguments --output $responseFile --write-out '%{http_code}'
        $exitCode = $LASTEXITCODE
        $body = Get-Content $responseFile -Raw

        return [PSCustomObject]@{
            StatusCode = [int]$statusCode
            ExitCode = $exitCode
            Body = $body
        }
    } finally {
        if (Test-Path $responseFile) {
            Remove-Item $responseFile -Force
        }
    }
}

function Invoke-SplunkApi {
    param(
        [Parameter(Mandatory = $true)]
        [ValidateSet('GET', 'POST')]
        [string]$Method,

        [Parameter(Mandatory = $true)]
        [string]$Uri,

        [hashtable]$Form,

        [int[]]$AllowedStatusCodes = @(200),

        [switch]$SkipJson
    )

    $args = @('-sS', '--fail', '-k', '-u', "admin:$splunkPassword")

    if ($Method -eq 'POST') {
        $args += '-X'
        $args += 'POST'

        foreach ($key in $Form.Keys) {
            $args += '--data-urlencode'
            $args += ("{0}={1}" -f $key, $Form[$key])
        }
    }

    $args += $Uri

    $response = Invoke-CurlRequest -Arguments $args
    if ($response.ExitCode -ne 0) {
        throw "curl request failed for $Uri"
    }

    if ($AllowedStatusCodes -notcontains $response.StatusCode) {
        $message = ''
        if ($null -ne $response.Body) {
            $message = $response.Body.Trim()
        }
        throw "Splunk request failed for $Uri with HTTP $($response.StatusCode): $message"
    }

    if ($SkipJson) {
        return $response.Body
    }

    if (-not $response.Body) {
        return $null
    }

    return $response.Body | ConvertFrom-Json
}

function Invoke-HecEvent {
    param(
        [Parameter(Mandatory = $true)]
        [string]$Body
    )

    $tempFile = [System.IO.Path]::GetTempFileName()

    try {
        $utf8NoBom = New-Object System.Text.UTF8Encoding($false)
        [System.IO.File]::WriteAllText($tempFile, $Body, $utf8NoBom)

        $response = Invoke-CurlRequest -Arguments @(
            '-sS',
            '-k',
            '-H', "Authorization: Splunk $hecToken",
            '-H', 'Content-Type: application/json',
            '--data-binary', "@$tempFile",
            $hecUri
        )
        if ($response.ExitCode -ne 0) {
            throw 'curl request to HEC failed.'
        }

        if ($response.StatusCode -ne 200) {
            $message = $response.Body.Trim()
            throw "HEC request failed with HTTP $($response.StatusCode): $message"
        }

        if ($response.Body) {
            return $response.Body | ConvertFrom-Json
        }
    } finally {
        if (Test-Path $tempFile) {
            Remove-Item $tempFile -Force
        }
    }

    return $null
}

function Get-SampleEventCount {
    $search = 'search index=main source="aiops_metrics" sourcetype="_json" | stats count'
    $response = Invoke-SplunkApi -Method POST -Uri 'https://localhost:8089/services/search/jobs/export' -Form @{
        search = $search
        output_mode = 'json'
    } -SkipJson

    if (-not $response) {
        return 0
    }

    $count = 0
    $response -split "`r?`n" | ForEach-Object {
        if (-not $_) {
            return
        }

        $row = $_ | ConvertFrom-Json
        if ($row.result.count) {
            $count = [int]$row.result.count
        }
    }

    return $count
}

function Ensure-SampleData {
    $expectedEvents = @(Get-Content $dataFile).Count
    $existingEvents = Get-SampleEventCount

    if ($existingEvents -ge $expectedEvents) {
        return [PSCustomObject]@{
            Imported = $false
            ExistingEvents = $existingEvents
            ExpectedEvents = $expectedEvents
        }
    }

    Get-Content $dataFile | ForEach-Object {
        $event = $_ | ConvertFrom-Json
        $body = @{
            sourcetype = '_json'
            source = 'aiops_metrics'
            index = 'main'
            event = $event
        } | ConvertTo-Json -Depth 4 -Compress

        Invoke-HecEvent -Body $body | Out-Null
    }

    return [PSCustomObject]@{
        Imported = $true
        ExistingEvents = Get-SampleEventCount
        ExpectedEvents = $expectedEvents
    }
}

function Upsert-SavedSearch {
    param(
        [Parameter(Mandatory = $true)]
        [hashtable]$CreateParams,

        [Parameter(Mandatory = $true)]
        [hashtable]$UpdateParams
    )

    $getResponse = Invoke-SplunkApi -Method GET -Uri "$mgmtBaseUri/saved/searches/${savedSearchNameEncoded}?output_mode=json" -AllowedStatusCodes @(200, 404) -SkipJson
    $statusPayload = $getResponse | ConvertFrom-Json

    if ($statusPayload.entry) {
        Invoke-SplunkApi -Method POST -Uri "$mgmtBaseUri/saved/searches/${savedSearchNameEncoded}?output_mode=json" -Form $UpdateParams | Out-Null
        return 'updated'
    }

    Invoke-SplunkApi -Method POST -Uri "$mgmtBaseUri/saved/searches?output_mode=json" -Form $CreateParams -AllowedStatusCodes @(201) | Out-Null
    return 'created'
}

function Wait-ForSearchJob {
    param(
        [Parameter(Mandatory = $true)]
        [string]$Sid,

        [int]$MaxAttempts = 15,

        [int]$DelaySeconds = 2
    )

    for ($attempt = 1; $attempt -le $MaxAttempts; $attempt++) {
        $job = Invoke-SplunkApi -Method GET -Uri "https://localhost:8089/services/search/jobs/${Sid}?output_mode=json"
        $entry = @($job.entry)[0]
        if ($entry -and $entry.content.isDone) {
            return
        }

        Start-Sleep -Seconds $DelaySeconds
    }

    throw "Search job '$Sid' did not complete within $($MaxAttempts * $DelaySeconds) seconds."
}

Invoke-SplunkApi -Method GET -Uri 'https://localhost:8089/services/server/info?output_mode=json' | Out-Null

$sampleDataStatus = Ensure-SampleData

$searchDefinition = 'index=main source="aiops_metrics" | spath | stats latest(latency) as latency latest(error_rate) as error_rate latest(traffic) as traffic latest(timestamp) as timestamp by service | eval latency=round(tonumber(latency), 2), error_rate=round(tonumber(error_rate), 4), traffic=tonumber(traffic) | table service latency error_rate traffic timestamp | sort service'

$savedSearchCreateParams = @{
    name = $savedSearchName
    search = $searchDefinition
    is_scheduled = '1'
    cron_schedule = '*/1 * * * *'
    'dispatch.earliest_time' = '-15m@m'
    'dispatch.latest_time' = 'now'
    description = 'Local AIOps sample metrics rollup for backend testing'
    disabled = '0'
}

$savedSearchUpdateParams = @{
    search = $searchDefinition
    is_scheduled = '1'
    cron_schedule = '*/1 * * * *'
    'dispatch.earliest_time' = '-15m@m'
    'dispatch.latest_time' = 'now'
    description = 'Local AIOps sample metrics rollup for backend testing'
    disabled = '0'
}

$savedSearchAction = Upsert-SavedSearch -CreateParams $savedSearchCreateParams -UpdateParams $savedSearchUpdateParams

$dispatchResponse = Invoke-SplunkApi -Method POST -Uri "$mgmtBaseUri/saved/searches/${savedSearchNameEncoded}/dispatch?output_mode=json" -Form @{} -AllowedStatusCodes @(201)
$sid = $dispatchResponse.sid

if (-not $sid) {
    throw 'Saved search dispatch did not return a SID.'
}

Wait-ForSearchJob -Sid $sid

$history = Invoke-SplunkApi -Method GET -Uri "$mgmtBaseUri/saved/searches/${savedSearchNameEncoded}/history?output_mode=json"
$results = Invoke-SplunkApi -Method GET -Uri "https://localhost:8089/services/search/jobs/${sid}/results?output_mode=json"

[PSCustomObject]@{
    saved_search = $savedSearchName
    saved_search_action = $savedSearchAction
    sample_data_imported = $sampleDataStatus.Imported
    indexed_sample_events = $sampleDataStatus.ExistingEvents
    expected_sample_events = $sampleDataStatus.ExpectedEvents
    sid = $sid
    history_entries = @($history.entry).Count
    result_rows = @($results.results).Count
} | ConvertTo-Json -Depth 5