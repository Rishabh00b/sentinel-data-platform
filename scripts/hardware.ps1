$os = Get-CimInstance Win32_OperatingSystem
$cpu = Get-CimInstance Win32_Processor
$drive = Get-PSDrive -Name (Get-Location).Drive.Name
[pscustomobject]@{
  OS = $os.Caption
  CPU = $cpu.Name
  LogicalProcessors = $cpu.NumberOfLogicalProcessors
  TotalRAMGiB = [math]::Round($os.TotalVisibleMemorySize / 1MB, 2)
  FreeRAMGiB = [math]::Round($os.FreePhysicalMemory / 1MB, 2)
  ProjectDriveFreeGiB = [math]::Round($drive.Free / 1GB, 2)
  Docker = (docker info --format '{{.ServerVersion}} {{.NCPU}} CPUs {{.MemTotal}} bytes')
  WSL = (wsl --status | Out-String)
} | ConvertTo-Json
