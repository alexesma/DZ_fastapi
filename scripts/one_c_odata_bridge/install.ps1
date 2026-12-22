# Run from Windows PowerShell as administrator, using the Windows account owning the VPN.
$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot
$taskName = 'DragonZap OData Bridge'
if (-not (Test-Path config.json)) { Copy-Item config.example.json config.json }
$config = Get-Content config.json -Raw | ConvertFrom-Json
$vpn = Get-VpnConnection -Name $config.vpn_name -ErrorAction SilentlyContinue
$allUsers = $false
if ($null -eq $vpn) {
    $vpn = Get-VpnConnection -Name $config.vpn_name -AllUserConnection -ErrorAction SilentlyContinue
    $allUsers = $true
}
if ($null -eq $vpn) { throw 'Create and connect the Rarus VPN in Windows Settings first.' }
if (-not $vpn.SplitTunneling -or -not $vpn.RememberCredential) {
    Set-VpnConnection -Name $config.vpn_name -SplitTunneling $true `
        -RememberCredential $true -AllUserConnection:$allUsers
}
$prefix = '172.22.37.40/32'
if ($prefix -notin @($vpn.Routes | ForEach-Object DestinationPrefix)) {
    Add-VpnConnectionRoute -ConnectionName $config.vpn_name -DestinationPrefix $prefix `
        -AllUserConnection:$allUsers
}
# Restrict the folder to this Windows user, Administrators and SYSTEM.
$identity = [Security.Principal.WindowsIdentity]::GetCurrent()
$userSid = $identity.User.Value
& icacls.exe $PSScriptRoot /inheritance:r /grant:r "*$($userSid):(OI)(CI)F" `
    '*S-1-5-18:(OI)(CI)F' '*S-1-5-32-544:(OI)(CI)F' | Out-Null
if ($LASTEXITCODE -ne 0) { throw 'Failed to protect the bridge folder.' }
$odataCredential = Get-Credential -UserName 'dz_integration' -Message '1C OData login and password'
$odataCredential | Export-Clixml odata-credential.xml
Read-Host 'DragonZap OData bridge token (from server)' -AsSecureString |
    Export-Clixml bridge-token.xml
$exe = Join-Path $env:SystemRoot 'System32\WindowsPowerShell\v1.0\powershell.exe'
$runPath = Join-Path $PSScriptRoot 'run.ps1'
& $exe -NoProfile -ExecutionPolicy RemoteSigned -File $runPath -CheckOnly
if ($LASTEXITCODE -ne 0) { throw 'Connection check failed. See bridge.log; task not installed.' }
$windows = Get-Credential -UserName $identity.Name `
    -Message 'Windows account password (not PIN), for running after restart before login'
if ($windows.UserName -ne $identity.Name) { throw 'Use the same Windows account.' }
$action = New-ScheduledTaskAction -Execute $exe `
    -Argument "-NoProfile -NonInteractive -ExecutionPolicy RemoteSigned -File `"$runPath`"" -WorkingDirectory $PSScriptRoot
$startup = New-ScheduledTaskTrigger -AtStartup
$repeat = New-ScheduledTaskTrigger -Once -At (Get-Date).AddMinutes(1) `
    -RepetitionInterval (New-TimeSpan -Minutes 5)
$settings = New-ScheduledTaskSettingsSet -MultipleInstances IgnoreNew -StartWhenAvailable `
    -ExecutionTimeLimit (New-TimeSpan -Minutes 30) -AllowStartIfOnBatteries `
    -DontStopIfGoingOnBatteries
Register-ScheduledTask -TaskName $taskName -Action $action -Trigger @($startup, $repeat) `
    -Settings $settings -User $identity.Name -Password $windows.GetNetworkCredential().Password `
    -RunLevel Limited -Force | Out-Null
Start-ScheduledTask -TaskName $taskName
Write-Host 'Installed. Check bridge.log and Task Scheduler. The email relay runs independently.'
