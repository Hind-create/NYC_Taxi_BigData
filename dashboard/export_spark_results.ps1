# Exporte les tableaux Spark (HDFS) vers dashboard/results/ pour le dashboard Streamlit.
# Prerequis : le NameNode monte ./dashboard/results (docker compose up -d apres mise a jour du compose).
$ErrorActionPreference = "Stop"
$dest = Join-Path $PSScriptRoot "results"
New-Item -ItemType Directory -Force $dest | Out-Null

Write-Host "Nettoyage des anciens exports (evite de melanger d'anciens fichiers part-*.parquet)..."
Get-ChildItem $dest -Exclude ".gitkeep" | Remove-Item -Recurse -Force

$exported = 0
foreach ($group in @("descriptive", "indicators")) {
    docker exec hdfs-namenode hdfs dfs -test -d /taxi/results/$group
    if ($LASTEXITCODE -ne 0) {
        Write-Host "Dossier HDFS /taxi/results/$group absent : ignore."
        continue
    }
    Write-Host "Export de /taxi/results/$group ..."
    docker exec hdfs-namenode hdfs dfs -get /taxi/results/$group /dashboard/results/$group
    if ($LASTEXITCODE -ne 0) { throw "Echec de l'export de /taxi/results/$group." }
    $exported++
}
if ($exported -eq 0) {
    throw "Aucun resultat dans HDFS. Lancer d'abord descriptive_analysis.py."
}
$n = (Get-ChildItem $dest -Recurse -Filter "part-*.parquet").Count
Write-Host "Export termine : $n fichiers Parquet. Lancer ensuite : streamlit run dashboard/app.py"
