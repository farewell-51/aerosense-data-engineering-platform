#!/usr/bin/env bash
set -e
BASE_URL="http://localhost:5050/api/v1"
echo "Health check"
curl -s "$BASE_URL/health" | python3 -m json.tool

echo "Sensors"
curl -s "$BASE_URL/sensors" | python3 -m json.tool

echo "Latest temperature"
curl -s "$BASE_URL/sensors/temperature/latest" | python3 -m json.tool

echo "Temperature stats"
curl -s "$BASE_URL/sensors/temperature/stats?days=5" | python3 -m json.tool

echo "Recent temperature anomalies"
curl -s "$BASE_URL/anomalies?sensor=temperature&limit=5" | python3 -m json.tool

echo "POST reading"
curl -s -X POST \
  "$BASE_URL/readings" \
  -H "Content-Type: application/json" \
  -d '{"sensor":"temperature","value":38.2,"unit":"C","source":"api-test"}' \
  | python3 -m json.tool

echo "Invalid days"
curl -s "$BASE_URL/sensors/temperature/stats?days=abc" | python3 -m json.tool

echo "Semantic validation 422"
curl -i -s -X POST \
  "$BASE_URL/readings" \
  -H "Content-Type: application/json" \
  -d '{"sensor":"radar","value":10}'

echo "Method not allowed"
curl -s "$BASE_URL/readings" | python3 -m json.tool
