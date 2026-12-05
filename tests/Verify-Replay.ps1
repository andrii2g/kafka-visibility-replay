#requires -Version 7.2
[CmdletBinding()]
param()

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $false

$root = Split-Path -Parent $PSScriptRoot
$project = Join-Path $root 'KafkaVisibilityReplay.csproj'

function Invoke-Replay {
    param([string[]] $ReplayArguments)

    $output = @(dotnet run --project $project --no-build -- @ReplayArguments 2>&1)
    [pscustomobject] @{
        ExitCode = $LASTEXITCODE
        Output = $output -join [Environment]::NewLine
    }
}

function Assert-ReplayTrace {
    param(
        [string] $Name,
        [string[]] $ReplayArguments,
        [string[]] $Expected
    )

    $result = Invoke-Replay -ReplayArguments $ReplayArguments
    $expectedTrace = $Expected -join [Environment]::NewLine
    if ($result.ExitCode -ne 0 -or $result.Output -cne $expectedTrace) {
        throw @"
$Name failed (exit code $($result.ExitCode)).
Expected:
$expectedTrace
Actual:
$($result.Output)
"@
    }

    Write-Output "PASS $Name"
}

dotnet build $project --nologo
if ($LASTEXITCODE -ne 0) {
    throw "Build failed with exit code $LASTEXITCODE."
}

$commitLog = Join-Path $root 'examples/commit.jsonl'
$abortLog = Join-Path $root 'examples/abort.jsonl'
$appendTransactional = 'offset=0 append value="transactional" transaction="T1"  high_watermark=1  lso=0 (exclusive)'
$appendOrdinary = 'offset=1 append value="ordinary"  high_watermark=2  lso=0 (exclusive)'
$commit = 'offset=2 commit transaction="T1"  high_watermark=3  lso=3 (exclusive)'
$abort = 'offset=2 abort transaction="T1"  high_watermark=3  lso=3 (exclusive)'
$beforeResolution = @(
    'Replaying from offset 0'
    $appendTransactional
    '  read_committed    new=[]  next=0'
    '  read_uncommitted  new=[0:"transactional"]  next=1'
    $appendOrdinary
    '  read_committed    new=[]  next=0'
    '  read_uncommitted  new=[1:"ordinary"]  next=2'
)
$uncommittedAfterResolution = '  read_uncommitted  new=[]  next=3'

Assert-ReplayTrace -Name 'wait and release both records on commit' -ReplayArguments @($commitLog) -Expected ($beforeResolution + @(
    $commit
    '  read_committed    new=[0:"transactional", 1:"ordinary"]  next=3'
    $uncommittedAfterResolution
))

Assert-ReplayTrace -Name 'wait and release only the ordinary record on abort' -ReplayArguments @($abortLog) -Expected ($beforeResolution + @(
    $abort
    '  read_committed    new=[1:"ordinary"]  next=3'
    $uncommittedAfterResolution
))

Assert-ReplayTrace -Name 'resume at offset 1 while the cutoff is 0' -ReplayArguments @($commitLog, '--from-offset', '1') -Expected @(
    'Replaying from offset 1'
    $appendTransactional
    '  read_committed    new=[]  next=1'
    '  read_uncommitted  new=[]  next=1'
    $appendOrdinary
    '  read_committed    new=[]  next=1'
    '  read_uncommitted  new=[1:"ordinary"]  next=2'
    $commit
    '  read_committed    new=[1:"ordinary"]  next=3'
    $uncommittedAfterResolution
)

$invalidLog = [IO.Path]::GetTempFileName()
try {
    [IO.File]::WriteAllLines($invalidLog, [string[]] @('{"type":"append","value":"valid"}', '{'))
    $result = Invoke-Replay -ReplayArguments @($invalidLog)
    $expectedLocation = [regex]::Escape("ERROR: ${invalidLog}:2:")
    if ($result.ExitCode -eq 0 -or $result.Output -cnotmatch $expectedLocation) {
        throw "Malformed log should fail and report line 2. Actual exit code $($result.ExitCode) and output:$([Environment]::NewLine)$($result.Output)"
    }

    Write-Output 'PASS malformed JSON reports the source line'
}
finally {
    Remove-Item -LiteralPath $invalidLog
}
