<#
.SYNOPSIS
  Registers a Windows scheduled task that starts the ResourceLock coordinator automatically
  (at logon by default, or at boot with -AtStartup), so federated `host:RESOURCE` locks keep
  working after a reboot.
.EXAMPLE
  powershell -NoProfile -File scripts\install-coordinator-task.ps1            # at logon, current user
  powershell -NoProfile -File scripts\install-coordinator-task.ps1 -AtStartup # at boot (needs elevation)
  powershell -NoProfile -File scripts\install-coordinator-task.ps1 -Remove
#>
param(
    [switch]$AtStartup,
    [switch]$Remove,
    [string]$TaskName = 'ResourceLock Coordinator'
)
$ErrorActionPreference = 'Stop'

if ($Remove) {
    Unregister-ScheduledTask -TaskName $TaskName -Confirm:$false
    Write-Host "Removed task '$TaskName'."
    return
}

$exe = (Get-Command ResourceLock -ErrorAction Stop).Source
$action = New-ScheduledTaskAction -Execute $exe -Argument 'coordinator --daemon'
$trigger = if ($AtStartup) { New-ScheduledTaskTrigger -AtStartup } else { New-ScheduledTaskTrigger -AtLogOn -User "$env:USERDOMAIN\$env:USERNAME" }
$settings = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries `
    -StartWhenAvailable -ExecutionTimeLimit ([TimeSpan]::Zero) -MultipleInstances IgnoreNew
if ($AtStartup) {
    # Runs without a logged-on user; needs elevation.
    $principal = New-ScheduledTaskPrincipal -UserId $env:USERNAME -LogonType S4U -RunLevel Limited
} else {
    $principal = New-ScheduledTaskPrincipal -UserId "$env:USERDOMAIN\$env:USERNAME" -LogonType Interactive -RunLevel Limited
}
Register-ScheduledTask -TaskName $TaskName -Action $action -Trigger $trigger -Settings $settings -Principal $principal -Force | Out-Null
Write-Host "Registered '$TaskName' ($exe coordinator --daemon, $(if ($AtStartup) {'at startup'} else {'at logon'}))."
Write-Host "Reminder: the federation port (51234) must not sit in a Windows excluded port range:"
Write-Host "  netsh int ipv4 show excludedportrange protocol=tcp"
