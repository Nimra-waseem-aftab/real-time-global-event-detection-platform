# WORLDINTEL historical module: GDELT files -> HDFS -> MapReduce + Spark -> Parquet.
# Run AFTER stopping the live module so the laptop only carries one stack:
#   docker compose stop producer stream dashboard
$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

docker compose up -d --build namenode datanode1 datanode2 datanode3 jupyter
Write-Host "Waiting for HDFS..." ; Start-Sleep -Seconds 20
docker compose exec namenode hdfs dfsadmin -safemode wait

docker compose run --rm producer python app/download.py 1
docker compose exec namenode bash -c "hdfs dfs -mkdir -p /raw && hdfs dfs -put -f /project/data/*.CSV /raw/"
docker compose exec namenode bash -c "hdfs dfs -rm -r -f /mapreduce"
docker compose exec namenode bash -c "cd /project/app && mapred streaming -files mapper.sh,reducer.sh -mapper 'bash mapper.sh' -reducer 'bash reducer.sh' -input /raw -output /mapreduce"
Write-Host "`nTop event countries (MapReduce):"
docker compose exec namenode bash -c "hdfs dfs -cat /mapreduce/part-* | sort -k2 -nr | head"
docker compose exec jupyter spark-submit --py-files app/common.py app/batch.py

Write-Host "`nHDFS UI: http://localhost:9870   Jupyter: http://localhost:8888"
Write-Host "Parquet results are in output/batch/ - the dashboard Analytics page reads them."
