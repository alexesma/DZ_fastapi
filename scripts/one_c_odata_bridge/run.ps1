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
        $json = ConvertTo-Json -InputObject $Body -Depth 30 -Compress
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
    $page = Invoke-BridgeRequest $api "$endpoint/pending?after_id=$cursor&limit=$pageLimit&include_reconciled=true"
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
    # Read a bounded page of each catalogue; only complete scans can be used to match.
    $catalogCollections = @{
        organization = 'Catalog_Организации'
        counterparty = 'Catalog_Контрагенты'; contract = 'Catalog_ДоговорыКонтрагентов'
        product = 'Catalog_Номенклатура'
        warehouse = 'Catalog_СтруктурныеЕдиницы'
    }
    $catalogFields = @{
        organization = 'Ref_Key,DeletionMark,Code,Description,ИНН,КПП'
        counterparty = 'Ref_Key,DeletionMark,Code,Description,ИНН,КПП'
        contract = 'Ref_Key,DeletionMark,Code,Description,Owner,Owner_Type,Организация_Key,ВидДоговора,НомерДоговора,ДатаДоговора'
        product = 'Ref_Key,DeletionMark,IsFolder,Code,Description,Артикул'
        warehouse = 'Ref_Key,DeletionMark,Code,Description'
    }
    try {
        $catalogJobs = Invoke-BridgeRequest $api "$endpoint/catalog-jobs"
        foreach ($job in @($catalogJobs.items)) {
            if ($catalogCollections[$job.kind] -ne $job.collection) { throw 'Unknown catalogue.' }
            try {
                $collection = [uri]::EscapeDataString($job.collection)
                $scan = if ($job.scan) { $job.scan } else { [guid]::NewGuid().ToString() }
                $data = Invoke-BridgeRequest $odata ($root + $collection +
                    '?$orderby=Ref_Key&$top=' + $job.limit + '&$skip=' + $job.offset +
                    '&$select=' + [uri]::EscapeDataString($catalogFields[$job.kind]) + '&$format=json')
                if ($data.'odata.nextLink' -or $data.'@odata.nextLink') {
                    throw 'Unexpected paginated catalogue response.'
                }
                $catalogRows = @($data.value | ForEach-Object {
                    if ($_.DeletionMark -isnot [bool] -or -not $_.Ref_Key) {
                        throw 'Incomplete catalogue record.'
                    }
                    @{
                        ref = $_.Ref_Key; code = $_.Code; name = $_.Description
                        inn = $_.ИНН; kpp = $_.КПП; article = $_.Артикул
                        owner = if ($_.Owner_Type -eq 'StandardODATA.Catalog_Контрагенты') { $_.Owner }
                        else { $null }
                        organization = $_.Организация_Key
                        role = $_.ВидДоговора; number = $_.НомерДоговора; date = $_.ДатаДоговора
                        deleted = $_.DeletionMark; folder = ($_.IsFolder -eq $true)
                    }
                })
                $catalogResult = Invoke-BridgeRequest $api "$endpoint/catalog-page" @{
                    kind = $job.kind; scan = $scan; offset = $job.offset; rows = $catalogRows
                }
                Write-BridgeLog "Catalogue $($job.kind): $($catalogRows.Count) rows; complete $($catalogResult.complete)."
            } catch {
                Write-BridgeLog "Catalogue $($job.kind) failed: $($_.Exception.Message)"
            }
        }
    } catch { Write-BridgeLog "Catalogue job discovery failed: $($_.Exception.Message)" }
    # Register balances are grouped at a fixed UNF time for every page.
    try {
        $balanceJobs = Invoke-BridgeRequest $api "$endpoint/balance-jobs"
        foreach ($job in @($balanceJobs.items)) {
            try {
                if ($job.period -notmatch '^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}$' -or
                    $job.offset -lt 0 -or $job.limit -ne 300) { throw 'Invalid balance cursor.' }
                switch ($job.kind) {
                    warehouse_balance {
                        $register = 'AccumulationRegister_ЗапасыНаСкладах'
                        $order = 'Номенклатура_Key,Организация_Key,СтруктурнаяЕдиница_Key'
                    }
                    accounting_balance {
                        $register = 'AccumulationRegister_Запасы'
                        $order = 'Номенклатура_Key,Организация_Key,СтруктурнаяЕдиница,СтруктурнаяЕдиница_Type'
                    }
                    default { throw 'Unknown balance register.' }
                }
                $dimensions = [uri]::EscapeDataString('Номенклатура,Организация,СтруктурнаяЕдиница')
                $url = $root + [uri]::EscapeDataString($register) +
                    "/Balance(Period=datetime'$($job.period)',Dimensions='$dimensions')" +
                    '?$orderby=' + [uri]::EscapeDataString($order) +
                    '&$top=' + $job.limit + '&$skip=' + $job.offset + '&$format=json'
                $data = Invoke-BridgeRequest $odata $url
                if ($null -eq $data.PSObject.Properties['value'] -or
                    $data.'odata.nextLink' -or $data.'@odata.nextLink') {
                    throw 'Unexpected balance response.'
                }
                $balanceRows = @($data.value | ForEach-Object {
                    $warehouse = if ($job.kind -eq 'warehouse_balance') { $_.СтруктурнаяЕдиница_Key }
                        else { $_.СтруктурнаяЕдиница }
                    $warehouseType = if ($job.kind -eq 'warehouse_balance') {
                        'StandardODATA.Catalog_СтруктурныеЕдиницы'
                    } else { $_.СтруктурнаяЕдиница_Type }
                    if (-not $_.Номенклатура_Key -or -not $_.Организация_Key -or
                        -not $warehouse -or -not $warehouseType -or $null -eq $_.КоличествоBalance) {
                        throw 'Incomplete balance row.'
                    }
                    @{
                        product = $_.Номенклатура_Key; organization = $_.Организация_Key
                        warehouse = $warehouse; warehouse_type = $warehouseType
                        quantity = $_.КоличествоBalance
                        amount = $_.СуммаBalance; net_amount = $_.СуммаБезНДСBalance
                    }
                })
                $saved = Invoke-BridgeRequest $api "$endpoint/balance-page" @{
                    kind = $job.kind; scan = $job.scan; offset = $job.offset; rows = $balanceRows
                }
                Write-BridgeLog "Balance $($job.kind): $($balanceRows.Count) rows; complete $($saved.complete)."
            } catch { Write-BridgeLog "Balance $($job.kind) failed: $($_.Exception.Message)" }
        }
    } catch { Write-BridgeLog "Balance job discovery failed: $($_.Exception.Message)" }
    # Full paged snapshots include documents made directly in UNF and return operations.
    try {
        $inboundJobs = Invoke-BridgeRequest $api "$endpoint/inbound-jobs"
        foreach ($job in @($inboundJobs.items)) {
            try {
                if ($job.collection -notin $allowed -or $job.limit -ne 50 -or $job.offset -lt 0) {
                    throw 'Unexpected inbound document job.'
                }
                $scan = if ($job.scan) { $job.scan } else { [guid]::NewGuid().ToString() }
                $data = Invoke-BridgeRequest $odata ($root + [uri]::EscapeDataString($job.collection) +
                    '?$orderby=Ref_Key&$top=' + $job.limit + '&$skip=' + $job.offset + '&$format=json')
                if ($null -eq $data.PSObject.Properties['value'] -or
                    $data.'odata.nextLink' -or $data.'@odata.nextLink') {
                    throw 'Unexpected inbound document response.'
                }
                $inboundRows = @($data.value | ForEach-Object {
                    if (-not $_.Ref_Key -or -not $_.Date -or $_.Posted -isnot [bool] -or
                        $_.DeletionMark -isnot [bool]) { throw 'Incomplete inbound document.' }
                    @{
                        ref = $_.Ref_Key; number = [string]$_.Number; date = $_.Date
                        posted = $_.Posted; deleted = $_.DeletionMark
                        operation = $_.ВидОперации; data = $_
                    }
                })
                $saved = Invoke-BridgeRequest $api "$endpoint/inbound-page" @{
                    kind = $job.kind; scan = $scan; offset = $job.offset; rows = $inboundRows
                }
                Write-BridgeLog "Inbound $($job.kind): $($inboundRows.Count) rows; complete $($saved.complete)."
            } catch { Write-BridgeLog "Inbound $($job.kind) failed: $($_.Exception.Message)" }
        }
    } catch { Write-BridgeLog "Inbound job discovery failed: $($_.Exception.Message)" }
    try {
        $importedDocs = Invoke-BridgeRequest $api "$endpoint/inbound-auto-documents" @{}
        if ($importedDocs.enabled) { Write-BridgeLog "Inbound drafts created: $($importedDocs.created)" }
    } catch { Write-BridgeLog "Inbound document import failed: $($_.Exception.Message)" }
    try {
        $imported = Invoke-BridgeRequest $api "$endpoint/inbound-auto-returns" @{}
        if ($imported.enabled) { Write-BridgeLog "Inbound returns created: $($imported.created)" }
    } catch { Write-BridgeLog "Inbound return import failed: $($_.Exception.Message)" }
    $results = [System.Collections.Generic.List[object]]::new()
    $missing = [System.Collections.Generic.List[object]]::new()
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
                $failedRefs = [System.Collections.Generic.HashSet[string]]::new()
                try {
                    $data = Invoke-BridgeRequest $odata ($root + $entity +
                        '?$filter=' + $filter + '&$format=json')
                    if ($data.'odata.nextLink' -or $data.'@odata.nextLink') {
                        throw 'Unexpected paginated OData result.'
                    }
                    $rows = @($data.value)
                } catch {
                    if ($_.Exception.Message -ne 'HTTP 500') { throw }
                    # Some UNF document collections reject Ref_Key filters. Read
                    # each document by its entity key and preserve unknown results.
                    Write-BridgeLog "OData $($group.Name): falling back to individual GUIDs."
                    $rows = [System.Collections.Generic.List[object]]::new()
                    foreach ($ref in $refs) {
                        try {
                            $key = "(guid'$([guid]$ref)')"
                            $row = Invoke-BridgeRequest $odata ($root + $entity + $key + '?$format=json')
                            if ($row.Ref_Key -ne [string]$ref) { throw 'Unexpected document GUID.' }
                            $rows.Add($row)
                        } catch {
                            if ($_.Exception.Message -in @('HTTP 401', 'HTTP 402', 'HTTP 403')) { throw }
                            if ($_.Exception.Message -ne 'HTTP 404') {
                                [void]$failedRefs.Add([string]$ref)
                                $failedGroups++
                                Write-BridgeLog "OData key lookup failed for $($group.Name): $($_.Exception.Message)"
                            }
                        }
                    }
                }
                foreach ($job in $slice) {
                    if (@($job.refs | Where-Object { $failedRefs.Contains([string]$_) }).Count -gt 0) {
                        continue
                    }
                    $matches = @($rows | Where-Object { $_.Ref_Key -in $job.refs })
                    if ($matches.Count -ne 1) {
                        $missing.Add(@{
                            event_id = $job.event_id; message_no = $job.message_no
                            sent_at = $job.sent_at; previous_received_at = $job.previous_received_at
                            reason = if ($matches.Count -eq 0) { 'missing' } else { 'ambiguous' }
                        })
                        continue
                    }
                    $row = $matches[0]
                    if ($row.Posted -isnot [bool] -or $row.DeletionMark -isnot [bool] -or
                        -not $row.Date -or -not $row.Number) { continue }
                    $lines = $null
                    if ($null -ne $row.PSObject.Properties['Запасы']) {
                        $lines = @($row.Запасы | ForEach-Object {
                            $productRef = $_.Номенклатура_Key
                            if (-not $productRef -and $_.Номенклатура_Type -eq
                                'StandardODATA.Catalog_Номенклатура') { $productRef = $_.Номенклатура }
                            $amount = if ($null -ne $_.Всего) { $_.Всего } else { $_.Сумма }
                            @{ ref = $productRef; quantity = $_.Количество; price = $_.Цена; amount = $amount }
                        })
                    }
                    $results.Add(@{
                        event_id = $job.event_id; message_no = $job.message_no
                        sent_at = $job.sent_at; previous_received_at = $job.previous_received_at
                        ref = $row.Ref_Key; number = $row.Number; date = $row.Date
                        posted = $row.Posted; deleted = $row.DeletionMark
                        audit = @{
                            party_ref = $row.Контрагент_Key; contract_ref = $row.Договор_Key
                            organization_ref = $row.Организация_Key
                            basis_ref = if ($row.ДокументОснование_Key) { $row.ДокументОснование_Key }
                                elseif ($row.ДокументОснование_Type -like 'StandardODATA.Document_*') {
                                    $row.ДокументОснование
                                } else { $null }
                            total = $row.СуммаДокумента; lines = $lines
                        }
                    })
                }
            } catch {
                if ($_.Exception.Message -in @('HTTP 401', 'HTTP 402', 'HTTP 403')) { throw }
                $failedGroups++
                Write-BridgeLog "OData request failed for $($group.Name): $($_.Exception.Message)"
            }
        }
    }
    # Keep transactions short when reconciling historical snapshots.
    $applied = 0
    $maxCount = [Math]::Max($results.Count, $missing.Count)
    for ($i = 0; $i -lt [Math]::Max(1, $maxCount); $i += 50) {
        $observed = @($results | Select-Object -Skip $i -First 50)
        $notFound = @($missing | Select-Object -Skip $i -First 50)
        $answer = Invoke-BridgeRequest $api "$endpoint/observations" @{
            items = $observed; missing = $notFound
        }
        $applied += $answer.applied
    }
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
