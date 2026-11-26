$base = "https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole"
$out = Join-Path $PSScriptRoot "..\data\raw"
New-Item -ItemType Directory -Force -Path $out | Out-Null
$ts = Get-Date -Format "yyyyMMdd_HHmmss"
curl.exe -s -L -o "$out\station_status_$ts.json" "$base/station_status.json"
if (-not (Test-Path "$out\station_information.json")) {
    curl.exe -s -L -o "$out\station_information.json" "$base/station_information.json"
}
Get-ChildItem $out | Select-Object Name, Length
