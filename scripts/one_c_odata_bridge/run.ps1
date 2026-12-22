# Windows PowerShell 5.1. Runs under the same Windows account that installed it.
param([switch]$CheckOnly)
$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot
Add-Type -AssemblyName System.Net.Http

function Write-BridgeLog([string]$Message) {
    $path = Join-Path $PSScriptRoot 'bridge.log'
    if ((Test-Path $path) -and (Get-Item $path).Length -gt 2MB) {
        Move-Item $path "$path.old" -Force
    }
    $line = "$(Get-Date -Format 'yyyy-MM-dd HH:mm:ss') $Message"
    Add-Content -Path $path -Value $line -Encoding UTF8
    Write-Host $line
}

function New-BridgeClient([bool]$UseProxy) {
    $handler = New-Object System.Net.Http.HttpClientHandler
    $handler.AllowAutoRedirect = $false
    $handler.UseProxy = $UseProxy
    $client = [System.Net.Http.HttpClient]::new($handler)
    $client.Timeout = [TimeSpan]::FromSeconds(25)
    return $client
}

function Invoke-BridgeRequest($Client, [string]$Url, $Body = $null) {
    if ($null -eq $Body) {
        $response = $Client.GetAsync($Url).GetAwaiter().GetResult()
    } else {
        $json = ConvertTo-Json -InputObject $Body -Depth 8 -Compress
        $content = [System.Net.Http.StringContent]::new(
            $json, [Text.Encoding]::UTF8, 'application/json')
        try { $response = $Client.PostAsync($Url, $content).GetAwaiter().GetResult() }
        finally { $content.Dispose() }
    }
    try {
        if (-not $response.IsSuccessStatusCode) {
            throw "HTTP $([int]$response.StatusCode)"
        }
        $text = $response.Content.ReadAsStringAsync().GetAwaiter().GetResult()
        return ConvertFrom-Json -InputObject $text
    } finally { $response.Dispose() }
}

$api = $null
$odata = $null
try {
    $config = Get-Content config.json -Raw | ConvertFrom-Json
    $credential = Import-Clixml odata-credential.xml
    $token = Import-Clixml bridge-token.xml
    if ($credential.UserName -ne 'dz_integration') {
        throw 'Use the dedicated dz_integration 1C account.'
    }
    $apiBase = [uri]$config.api_base_url
    $odataBase = [uri]$config.odata_url
    if ($apiBase.Scheme -ne 'https' -or $apiBase.Host -ne 'dragonzap.online' -or
        $apiBase.AbsolutePath.TrimEnd('/') -ne '/api' -or $apiBase.UserInfo -or
        $apiBase.Port -ne 443 -or $apiBase.Query -or $apiBase.Fragment -or
        $odataBase.Host -ne '172.22.37.40' -or $odataBase.UserInfo -or
        $odataBase.Scheme -notin @('http', 'https') -or -not $odataBase.IsDefaultPort -or
        $odataBase.Query -or $odataBase.Fragment -or
        $odataBase.AbsolutePath -ne '/1R104480/1R104480_UNF30_qwfnkms98e/odata/standard.odata/') {
        throw 'Unexpected API or OData address; check config.json.'
    }
    $limit = [int]$config.batch_size
    if ($limit -lt 1 -or $limit -gt 500) { throw 'batch_size must be 1..500.' }
    $vpn = Get-VpnConnection -Name $config.vpn_name -ErrorAction SilentlyContinue
    if ($null -eq $vpn) {
        $vpn = Get-VpnConnection -Name $config.vpn_name -AllUserConnection
    }
    if (-not $vpn.SplitTunneling) { throw 'Enable split tunneling on the Rarus VPN.' }
    if ($vpn.ConnectionStatus -ne 'Connected') {
        Write-BridgeLog 'Connecting Rarus VPN using saved Windows credentials.'
        & "$env:SystemRoot\System32\rasdial.exe" $config.vpn_name | Out-Null
        if ($LASTEXITCODE -ne 0) { throw "VPN connection failed (RAS $LASTEXITCODE)." }
    }
    $api = New-BridgeClient $true
    $secret = [System.Net.NetworkCredential]::new('', $token).Password
    $api.DefaultRequestHeaders.Add('X-One-C-Bridge-Token', $secret)
    $odata = New-BridgeClient $false
    $auth = $credential.UserName + ':' + $credential.GetNetworkCredential().Password
    $basic = [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes($auth))
    $odata.DefaultRequestHeaders.Authorization =
        [System.Net.Http.Headers.AuthenticationHeaderValue]::new('Basic', $basic)
    $endpoint = $apiBase.AbsoluteUri.TrimEnd('/') + '/1c/odata-bridge'
    $root = $odataBase.AbsoluteUri.TrimEnd('/') + '/'
    $fields = 'Ref_Key,Number,Date,Posted,DeletionMark'
    $allowed = @('Document_РасходнаяНакладная', 'Document_ПриходнаяНакладная',
        'Document_ОприходованиеЗапасов', 'Document_СписаниеЗапасов',
        'Document_ЗаказПокупателя', 'Document_ЗаказПоставщику')
    $cursor = 0
    if ((Test-Path 'cursor.txt') -and -not $CheckOnly) {
        $cursor = [long](Get-Content 'cursor.txt' -Raw)
    }
    $pageLimit = if ($CheckOnly) { 1 } else { $limit }
    $page = Invoke-BridgeRequest $api "$endpoint/pending?after_id=$cursor&limit=$pageLimit"
    $entity = [uri]::EscapeDataString('Document_РасходнаяНакладная')
    $probe = Invoke-BridgeRequest $odata ($root + $entity +
        '?$top=1&$select=' + $fields + '&$format=json')
    if ($CheckOnly) {
        $sample = @($probe.value | Select-Object -First 1)
        if ($sample.Count -eq 1) {
            $ref = [guid]$sample[0].Ref_Key
            $filter = [uri]::EscapeDataString("Ref_Key eq guid'$ref'")
            $found = Invoke-BridgeRequest $odata ($root + $entity +
                '?$filter=' + $filter + '&$select=' + $fields + '&$format=json')
            $matching = @($found.value | Where-Object { $_.Ref_Key -eq [string]$ref })
            if ($matching.Count -ne 1 -or $matching[0].Posted -isnot [bool] -or
                $matching[0].DeletionMark -isnot [bool]) {
                throw 'OData GUID/Posted/DeletionMark verification failed.'
            }
        }
        Write-BridgeLog 'Check OK: VPN, API authorization, OData document read.'
        exit 0
    }
    $results = [System.Collections.Generic.List[object]]::new()
    $failedGroups = 0
    foreach ($group in @($page.items | Group-Object collection)) {
        if ($group.Name -notin $allowed) { throw 'Unexpected document collection.' }
        $entity = [uri]::EscapeDataString($group.Name)
        $jobs = @($group.Group)
        for ($offset = 0; $offset -lt $jobs.Count; $offset += 10) {
            $slice = @($jobs[$offset..([Math]::Min($offset + 9, $jobs.Count - 1))])
            $refs = @($slice | ForEach-Object { $_.refs } | Sort-Object -Unique)
            $filters = @($refs | ForEach-Object { "Ref_Key eq guid'$([guid]$_)'" })
            $filter = [uri]::EscapeDataString(($filters -join ' or '))
            try {
                $data = Invoke-BridgeRequest $odata ($root + $entity +
                    '?$filter=' + $filter + '&$select=' + $fields + '&$format=json')
                if ($data.'odata.nextLink' -or $data.'@odata.nextLink') {
                    throw 'Unexpected paginated OData result.'
                }
                foreach ($job in $slice) {
                    $matches = @($data.value | Where-Object { $_.Ref_Key -in $job.refs })
                    if ($matches.Count -ne 1) { continue }
                    $row = $matches[0]
                    if ($row.Posted -isnot [bool] -or $row.DeletionMark -isnot [bool] -or
                        -not $row.Date -or -not $row.Number) { continue }
                    $results.Add(@{
                        event_id = $job.event_id; message_no = $job.message_no
                        sent_at = $job.sent_at; previous_received_at = $job.previous_received_at
                        ref = $row.Ref_Key; number = $row.Number; date = $row.Date
                        posted = $row.Posted; deleted = $row.DeletionMark
                    })
                }
            } catch {
                $failedGroups++
                Write-BridgeLog "OData request failed for $($group.Name): $($_.Exception.Message)"
            }
        }
    }
    $answer = Invoke-BridgeRequest $api "$endpoint/observations" @{
        items = @($results.ToArray())
    }
    $applied = $answer.applied
    # Advance past missing/failed documents so the oldest failures cannot starve the queue.
    Set-Content 'cursor.tmp' -Value $page.next_after_id -Encoding ASCII
    Move-Item 'cursor.tmp' 'cursor.txt' -Force
    Write-BridgeLog "Checked $(@($page.items).Count); found $($results.Count); applied $applied; failed groups $failedGroups."
    if ($failedGroups -gt 0) { exit 1 }
} catch {
    Write-BridgeLog "Bridge failed: $($_.Exception.Message)"
    exit 1
} finally {
    if ($null -ne $odata) { $odata.Dispose() }
    if ($null -ne $api) { $api.Dispose() }
}
